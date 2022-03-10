We are currently trying to get a brief understanding of how Kafka behaves on long-running tasks in the SCDF environment. To keep you in the loop and present our current understanding of the situation, here is a brief overview:

We changed our demo-processor to simulate a long-running task by using a Thread.sleep(600000) in the source code. In short, the processor is designed as follows:

    public Function<Object, Object> process() {
      return in -> {
        Thread.sleep(600000);
        return in;
      }
    }

So our processor is taking 10 minutes to process one message and is unable to process any other messages in the meanwhile. From what we understood before, without any additional changes in the Kafka Lifecycle, the behaviour should be as follows:

 1. Processor polls new message
 1. Processor starts processing on message
 1. After reaching the poll-Timeout (Default: 5min), the processor stops the Heartbeat
 1. After reaching the heartbeat-timeout (Default: 45s), the broker marks the consumer as dead and restarts it. 
 1. A new consumer should be present in the system and the message should be ingested again on this new processor.

From our tests, we could not provoke this behaviour. The message was processed successfully and the consumer was not restarted. After processing the first message it regularly received a new message and continued processing. One thing we could observe in the logs was that point 3 was reached by the system:

```
2022-03-07 09:17:34.388  INFO 1 --- [| scdf-multidlq] o.a.k.c.c.internals.AbstractCoordinator  : [Consumer clientId=consumer-scdf-multidlq-2, groupId=scdf-multidlq] Member consumer-scdf-multidlq-2-89603b5c-adc8-4b15-8b2c-8f43fb176247 sending LeaveGroup request to coordinator kafka-cluster-kafka-0.kafka-cluster-kafka-brokers.infra.svc.cluster.local:9092 (id: 2147483647 rack: null) due to consumer poll timeout has expired. This means the time between subsequent calls to poll() was longer than the configured max.poll.interval.ms, which typically implies that the poll loop is spending too much time processing messages. You can address this either by increasing max.poll.interval.ms or by reducing the maximum size of batches returned in poll() with max.poll.records.
```

The processor signals, that the poll-Timeout was reached and a "LeaveGroup" Event was sent to the broker. However, nothing happens afterwards and processing continues as if nothing happened. On the second message, this log does not appear again. 

On a second test, we tried to introduce up-scaling to the system of long-running tasks. We let SCDF create the Kafka topic with 4 partitions and started with 2 processors. After a while (roughly 3-4 minutes) we scaled the processors to 4 and observed the system. 

The expectation was that as soon as new consumers are trying to enter the consumer-group, some rebalancing is happening and the consumers get started right away, as enough load is on the system. However, we could observe, that our new consumers are waiting for quite a while before actually joining the consumer-group and receiving the first message:

```
 2022-03-07 09:07:48.397  INFO 1 --- [           main] d.s.u.UsageCostProcessorKafkaApplication : Started UsageCostProcessorKafkaApplication in 57.786 seconds (JVM running for 60.403)
 2022-03-07 09:12:34.111  INFO 1 --- [container-0-C-1] o.a.k.c.c.internals.AbstractCoordinator  : [Consumer clientId=consumer-scdf-multidlq-2, groupId=scdf-multidlq] Successfully joined group with generation Generation{generationId=18, memberId='consumer-scdf-multidlq-2-89603b5c-adc8-4b15-8b2c-8f43fb176247', protocol='range'}
 2022-03-07 09:12:34.610  INFO 1 --- [container-0-C-1] d.s.u.UsageCostProcessorKafkaApplication : For testing long-running tasks: Processor waits for 10 minutes.
```

This observation means, that the current system behaviour is to block the rebalancing for as long, as the current consumers are busy processing a message. As soon as the consumer tries to poll a new message, its partitions are part of a rebalancing. In fact, the partitions of the two consumers are rebalancing separately from another. 

The current observations would mean two different things:

 1. We would not need to implement any changes on the Kafka Lifecycle in order to process long-running tasks. Consumers are not terminated after reaching the poll-Timeout and continue processing normally.
 1. However rebalancing is blocked even when new consumers are entering the system. For long-running tasks, this states a problem, as if the first message takes for example 3 hours, only after the processing of this first message all newly created processors would be able to receive a message.

Currently, we are trying to hook up into the BindingsLifecycleController (instantiated as a bean by Spring) in order to modify this behaviour. We will report back with further results as soon as we could achieve our goal of modifying the above behaviour.

***

For the timeout problem I see two different solutions:

  1. Increase the max.poll.timeout.ms
   As you proposed we could just increase the timeout of the poll. This would have a few drawbacks, as I pointed out earlier, but would work fine for the happy world scenario. The timeout would be to be determined in extensive testing in the integration environment in order to make sure, those are configured for each IPF correctly, as each one will have different processing durations.

  2. RecordInterceptor
   I was able to (very hacky) circumvent the wrapping layers of Spring and got a direct connection to the KafkaConsumer. I was, therefore, able to test our pause and resume mechanism successfully and can report, that our predictions are correct, that this would indeed keep the consumer inside the consumer group. Sometimes the application will throw some kind of error, that the KafkaConsumer is not save for use in multithread environments, but the application was still executing the business logic fine, at least from what I could see. If we would reduce the amount of access on the PollRunner-Thread to the KafkaConsumer we would keep those error messages to a bare minimum and could use this solution in order to achieve the behaviour we want, without increasing the max.poll.timeout.ms parameter.

I think it is important to think carefully about the two important requirements we have regarding these solutions: First, we want to prohibit, that our system will duplicate any messages. I think both solutions work fine in this regard, as we make sure, that the consumer is not thrown out of the group, and the message is not distributed to another consumer. One scenario to keep in mind with the first solution is, that we can still run into the initial problem with the timeout when we have a longer running processing than expected and configured.

Secondly, we don't want to lose any messages. Again I think both solutions fit this requirement, however, it might be necessary to have a timeout logic for the IPF inside the Execution Worker (which is afaik already implemented) for the second solution, so the processor is not running indefinitely.

***

In the presentation on 10.03.22 of the Trade-Offs between Airbus, CS and Werum it was proposed to use a combination of max.poll.timeout.ms and a similar timeout in a liveliness probe for Kubernetes to timely get rid of any "Zombie"-Consumers in the system.