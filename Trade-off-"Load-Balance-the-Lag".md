
# Context
Even though in common language a lot of people are talking about Kafka queues this is not precise as it organizes messages into topics. The difference behind this is that for increasing the overall throughput of the system, the messages are not stored in a single queue, but instead in so-called "partitions".

How many partitions are used for a topic, can be individually decided when the topic is created. Normally each consumer reading from these topics shall have an individual partition. However, it is also possible that a consumer is handling two or more partitions at the same time.

Each time the amount of consumers within the system is changed, Kafka will reassign the partitions to the known consumers. This operation will be called "rebalancing". During this activity, all consumers will not be able to work for a short amount of time until the rebalance is settled.

Each time a consumer is reading from a partition, it needs to acknowledge the message to confirm that it was received and processed successfully. After this, the Kafka broker will increase the offset for that consumer to store how far the messages had been read.

Thus it shows another difference between Kafka and a queue based system. While in a queue it is possible to remove an item, this concept does not exist for Kafka. Kafka is more like a log where new messages are appended and the broker just stores how far the messages have been read by the client already. Messages are just removed if reaching a retention criterion (e.g. after a certain amount of time).

Due to the nature of the way how Kafka organizes its messages, there are a few challenges for the Reference System that are tackled within this trade-off.

Typical Kafka tasks are normally fast running activities that are read from the topic, transformed into something and then can be acknowledged to ensure it is not processed again. However, in the Reference System, not all requests can be finished fast and additionally have a big variety on the amount of time that is required to finish the processing operation.

This introduces a few new issues that will be analyzed in the next sections.

# Problem with different running times

![e4d0365ac91f4a63a63cd0da1dcd5381](https://user-images.githubusercontent.com/88133065/155998964-3c982d8f-ab20-433e-8d0e-814416cd5df2.png)



This diagram shows a typical situation that might occur for example during the compression operation of the system. In this example, the topic for the compression jobs is organized within 3 partitions. Each consumer for this topic is handling one partition.

At the moment all partitions are shared across the partitions evenly as would be the case with a round-robin mechanism where the producer is adding a new message evenly across the system. 

At first glance, this starting scenario seems to be optimal as all consumers will be able to be used and able to process requests. However as pointed out, especially during long-running activities it is not the number of messages that matters, but the tasks they represent.

Let's assume that partitions 1 and 2 might just contain compression jobs for very small files (e.g. 15 MB) and thus can be compressed in a very fast manner. Consumer 3 however contains very huge files (e.g. 2 GB) that will take way longer to be completed. So after a few minutes, we are having the following situation within the system.

![667cc0ac5a7d460e930beb6726631b1b](https://user-images.githubusercontent.com/88133065/156011971-40f803b7-796e-42bd-97c8-944b5002cfc3.png)


Consumer 1 and Consumer 2 already finished their activities and processed all the messages that had been assigned to them. Thus they are having at the moment no work to do anymore because if they are requesting the broker for a new message, they will not receive any new work.

The situation for Consumer 3 and its partition is different, however. It did just finish a few messages and still processing the big files. Thus the partition does contain multiple messages that not had been read and are queued up behind the current tasks.

This behaviour might not match the expectation of an operator that wants to ensure that all working nodes that are existing are also used as long as there are requests within the system that needs to be processed. If this would be a queue, the expectation would be that they are taking over some of the messages that are currently not processed from Partition 3.

This is however not how Kafka is working and thus we have two unused working nodes and another one under high pressure not able to finish its tasks. While in systems with a very short processing time or with tasks having a similar the impact would be rather low, this can escalate quickly in the Reference System for long-running activities like compression and the actual IPF processing.

This behaviour might not match the expectation of an operator as all three consumers are doing the same tasks and the expectation would be that all consumers take new messages from the topic until everything is processed. Due to the partition handling of Kafka, we are however having 2 consumers idle while one is still busy and having tasks queued up.

## Possible Approach

The goal shall be that the partitions are filled up evenly and avoid a single partition having a huge lag compared to the other ones.

Basically there are two possible approaches to minimize the lag. The producer can decide on which partition a message will be placed. So when the message is created, it can try to minimize the lag of the partitions.

The second approach is to modify the strategy of the consumers when a rebalance operation occurs. This does especially happen if the workers are scaling and new consumers being added or removed from the system.  

### Partition selection strategy

#### Default Partitioner
The default partitioner is the old default Partitioner of Kafka and following this strategy:
* If a partition is specified in the record, use it
* If no partition is specified but a key is present choose a partition based on a hash of the key
* If no partition or key is present choose the sticky partition that changes when the batch is full.

Pro:
- Simple approach

Con:
- Default Partition is known to have especially for fast running messages a high latency and thus KIP-480 was raised already

While being an easy to understand approach, this strategy does not help with much in our context. We still have either to decide where to put the message or trust on the hask mechanism. Especially as the Stick Partitioner was a developed as a successor, using the Default Partitioner doesn't make any sense.

#### Sticky Partitioner
There had been already some drawbacks of the Default Partition identified and thus KIP-480 was raised. The idea behind this partitioner is that it does not always switch to another partition, but to stick to the choosen partition until a certain amount of batches had been filled. Especially when using bigger batch sizes the latency can be controlled quite well.

Pro:
- Working better than the Default Partitioner

Con:
- Not giving any special gains with tasks having a different running time

The Sticky Partitioner does focus especially on fixing issues with the latency of the system. While being very useful when processing lots of short running tasks, this is not a typical scenario of our domain.

#### Round Robin Approach
One of the default behaviours of Kafka is the round round approach that will simply publish the messages eveningly accross the partitions. No other logic will be applied and thus the messages are just assigned by order evenly accross the partitions.

Pro:
- Very simple and easy to understand approach

Con:
- Just working fine with messages having similiar running times.

Round Robin is an extremly simply approach of load balancing, however it does not optimize anything. While working rather effective with tasks having a similiar running time, it will not help much in typocal EO scenarios.

#### S1 PRO Approach
When a new message is created, the producer can decide to which partition the message will be added. An approach like using Round Robin assignation is not a good approach as the running time of the tasks can be different.

A possible workaround would be that the producer is instead of checking the current lag of each partition and adding the message to the partition having the small lag at the moment.

![69c992b49b704d1ba26eff75fe647d59](https://user-images.githubusercontent.com/88133065/155999198-b464b648-c96a-45a9-ad09-916bed244ee5.png)


For example, if partition 1 is filled up with messages. Partition 3 does have a smaller lag and already processed a few messages. Partition 2 however just have one unprocessed message within the partition and will run out of requests soon.

In this case, partition 2 would have the smallest lag and the produce shall add the new message into that partition to ensure that all of the partitions are having a similar amount of tasks assigned.

Especially in a situation where lots of new messages are created regularly this approach would help to keep all consumers busy. So if a consumer finishes his tasks in a fast manner, its partition will automatically be added new messages.

With a generic approach, it is not possible to estimate the duration that is left on the partition. While this would be in theory possible with the compression workflow, the running time of IPF processing cannot be predicted easily. So having a partitioner that is aware of the running time, would just add complexity to the system. 

In the S1PRO software a lag based partitioner was implemented, that determines the lag for each consumer and partition and then sends the message to a partition of the consumer with the lowest lag. This approach aims to evenly spread the load on all consumers listening on a given topic. 

Pro:
- This strategy had been used in S1PRO software already and no know drawbacks are known
- If this strategy cannot be applied it will be automatically fallback to the DefaultPartitioner

Con:
- It needs to be implemented and maintained by the Consortium
- Just working fine as long as regularily new messages are produced

This strategy had been used in S1PRO context and was working extremly fine there. There are some minor modification required for an implementation in SCDF context, however the code is existing already as well. Because the partitioner is checking the lag of the partition it can optimize where published messages are placed upon. 

### Consumer Partion Assignor

Another approach is to modify the behaviour of the consumers. Each partition is assigned to a consumer by the leader of the Kafka cluster. When there are more partitions than consumers existing in the system it is also possible that to one consumer multiple partitions are assigned.

Every time the amount of consumers in the system is modified the leader will do a rebalance operation and reassign the partitions to the consumers. Kafka contains a number of already implemented 

PartitionAssignmentStrategies but is also allowing custom strategies to be implemented and used.

#### RangeAssignor
This assignor is the default strategy that is used by Kafka. This assignor aims to colocalize the partitions of multiple topics. This is archieved by ordering the consumers member_id as known by the broker lexicographically and then give out the partitions in a numeric order.

![9a16aae8d6934ac09bb1e7ae39c1195a](https://user-images.githubusercontent.com/88133065/155999283-87d55d05-262c-4724-b922-9a96f87d70af.png)


As shown in the diagram this will cause that the Consumer 2 will have th same partition number assigned by both topics.

Pro:
- it is the default strategy

Con:
- documentation is clearly saying that if colocalization of partition is not needed, the default strategy shall not be used
- Our system rarely having multiple consumers reading on multiple topics. Especially when priority is realized via timeliness.

The approach of ordering the messages to ensure that if multiple topics are read by a consumer are grouped together are helping in some scenarios. Usually it will not be relevant for the RS to group the partitions of different topic, nor does it help with the problem of the different processing times.

#### StickyAssignor
The sticky assignor is similiar to the idea used for the partition as well and behaving similiar to a round robin approach. While the round robin does not follow any rule to split the partitions evenly accross the consumers, the sticky assignor will attempt to keep the partition movement at a minimum. Thus the consumers will "stick" to the partitions whenever possible.

![430cfa0fb6a74b0994a6232c8fc0791c](https://user-images.githubusercontent.com/88133065/155999317-fd25293b-75dd-4573-abf7-7bce8e3b1558.png)


Pro:
- Decreasing the latency of the operation
- Minimize effort to reshuffel the system
- Shall be effective when system is scaled often

Con:
- Not issues the problem of different processing time

While being a very effective algorithms when new nodes are joining the cluster regularily, it might not helping particularily with long running tasks that still might generate a huge lag on the partitions.

#### LagBasedPartitionAssignor
The idea of implementing a strategy that does honour the existing lag within the system can be also used for the assignor. At each rebalancing the consumer group could determine the lag of the different partitions and afterwards assign the partitions so, that the lag is evenly spread on all consumers. 

This approach is already implemented by the community by the kafka-lag-based-assignor (https://github.com/grantneale/kafka-lag-based-assignor) and thus can be easily dropped in into an existing project.

In order to explain the behaviour of the assignor, we are comparing it with the default implemented RangeAssignor:

![8cb8f8a6580b4cebad162653d33c2682](https://user-images.githubusercontent.com/88133065/155999435-bff84a72-d239-435d-a8dc-07a992ed52b0.png)



Using the LagBasedPartion Assignor however, we would have the following situation:

![8497c7f5f3ab49b7a27327f9a3f2e5a8](https://user-images.githubusercontent.com/88133065/155999454-55284d07-3597-4414-b8dc-10975f5fbd77.png)


Thus the lag between of the partitions are shared across the existing consumers way better than sing the Range Assignor. This situation will of course also scale when more consumers are existing as the decision is made on the current lag.

Pro:
- Intuitive approach for handling the lag with long running tasks
- Existing solution not requiring to write new code

Con:
- External dependency on other project (might be an issue with major kafka upgrades)

This assignor shall be effective when it comes to avoid a huge lag on the partitions as it will attempt optimize the partition selection.

# Conclusion

There are basically two places where we can adjust the handling of the kafka partitions within the Reference System. Using the way how the messages are assigned by the producer and the strategy how the consumers will be rebalanced.

For the producer side, the strategy used by S1PRO seems to be superior and also intuitive when facing the situation of having long running tasks within the system. Especially in situation where new messages are generated regularily, the new tasks will be added to the partition with the lowest lack and thus ensure that the workers with less work will receive the new tasks.

On the consumer side however, it shall be noted that the rebalancing operation within a clustered kafka having multiple partions and consumers can easily be a non-trivial tasks and thus being a slow operation as the coordination itself is using time.

Before the cluster is settling again a rebalance can easily cause an additional lag. Thus the situation cannot be avoided totally as by design it is wanted behaviour that the system itself is scaled and thus also new consumers will join or being removed from the system again. 

Thus it would make sense to have a lag based assignor used here as well to ensure that the lag is distributed evenly across the consumers. So once a rebalance occurs the current lag will be honored.

There had not been any issues identified with having a lag based approach on consumer and producer side at the same time. Thus it is recommended to go for a mixed approach.

*Some Pictures referenced from https://medium.com/streamthoughts/understanding-kafka-partition-assignment-strategies-and-how-to-write-your-own-custom-assignor-ebeda1fc06f3*