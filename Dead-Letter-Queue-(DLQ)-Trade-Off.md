# Introduction
When designing a cloud-based processing system in the Earth Observation domain you have to keep in mind that the world is not always working as expected and unexpected situations might happen. Thus the system needs to be robust enough to detect issues automatically and allow an easy way for operators to fix an issue and restart the request.

Usually to ensure that no messages are getting lost in an enterprise application, so-called 
"dead letter queues" (DLQ) are used. If an error is detected, the message is usually forwarded to this queue. The operator can then monitor that queue to detect those messages that could not be processed correctly and might require his attention. After fixing the situation the message can be resubmitted from this queue to continue the processing of that message.

The Reference System V1.1 will be using SCDF and Kafka. This trade-off tackles the different possible approaches that could be used to implement a DLQ to it. Additionally, it will highlight some of the problems that might occur. Starting with the issue that a topic is not a queue.

# Possible error classes
Within the operational system multiple different error classes might occur and lead to a situation in which the message could not be processed as expected. The following sections are giving a brief overview of these types of errors and possible recovery strategies for each of them.

The following diagram is giving an overview of the error classes that had been identified:

![error_class_overview](https://user-images.githubusercontent.com/89203461/155108607-5b3c9c37-1b32-48b0-ba3c-d4bf70d3d20c.png)

## Routing issues
Once a request had been finished successfully, it will produce a new message with the results of the processing to the downstream consumer system. However, there might be situations where it is simply not possible to route the message to the topic.

This situation might happen if the deployment of a component is not finished or the addon is not loaded. The topic had not been created for some deployment reason yet or it might be a plain configuration issue.

It would be fatal if the message would simply disappear from the system without anyone's notice. This kind of error can be easily tackled in the SCDF layer and does not require a specific modification to the software. If the target does not exist, the system can perform multiple retry attempts to give the opposite system the chance to fully deploy meanwhile.

After a certain amount of failures, the system might give up and forward the message to the DLQ so that the operator can investigate the reason for the failure.

One thing to mention, by default SCDF is configured to automatically create topics inside of Apache Kafka onto which messages are sent. To receive these routing errors, it is advised to disable this auto-creation feature and to create the Kafka topics externally. If this would not be the case, any configuration errors may result in messages being sent to topics, that no consumers are listening to. As this procedure is already planned for the delivery of the RS-Addon and RS-core components (inside of the additional_resources folder) this may not be of any further concern.

## Malformed / Serialization issues
It might additionally happen that some messages do not match the expectations and consumers aren't able to read the messages correctly. This kind of error might occur on different layers of the software.

The first layer this kind of error may occur in is the serialization of the message inside of the Kafka binder. One example is, that a simple string has been injected into a Kafka topic, while the consumer is assuming that all messages are formatted in JSON. The serialization of the message fails and the consumer will raise an exception as the message couldn't be read correctly. 

When one message is successfully read in this first layer, it is still a possibility, that the message is not compatible with the consumer. E.g. if the mission id is unknown by the system, or the message of concern is of a different kind than the consumer is expecting (CatalogEvent vs. ProductionEvent). 

Both scenarios need to be tackled in the same way. It does not make any sense to perform an additional retry attempt as the malformed message will still be invalid and resending it to the system will lead to the same result. So once the system detects an invalid message, it can be directly forwarded to the DLQ for further investigations of an operator to find the root cause of the error.

## Processing errors
The previous sections are describing issues that might be also happening in other cloud-based processing systems and allow generic handling of messages and the DLQ.

However a common scenario for the Reference System is that there is no problem within the SCDF layer, but an error is raised during the processing itself. These situations might be actually more difficult to tackle.

Normally the execution worker is performing the execution of the IPF that will do the actual processing on the earth observation data. Usually, this will be based on the ESA Generic ICD that will be using exit codes to communicate processing errors to the management layer.

Thus if the execution worker is detecting a processing error its message can be sent to the DLQ as well as this will be normally a situation requiring further investigations on the system by an operator.

However, the restart scenario of this kind of error might be more complex. On the one hand, it might be that the error was occurring due to some system anomaly and it would be sufficient to inject the message again from the DLQ to the original topic and repeat the same operation.

There might be however situations where this would lead to the same error as the origin of the issue is not the execution, but the preparation of the production that occurs not by the execution worker, but the preparation worker. As the name indicates the execution worker will just execute the job, while the preparation worker is preparing it.

The preparation worker will use the task table to verify what kind of inputs are required for processing. It might be that these inputs are however not sufficient and causing the actual processing error. Thus it needs to be possible for the operator to not just simply restart the processing again, but to resubmit the message and enforce the preparation worker to prepare the production again from the scratch.

The preparation worker does select the expected input products for processing from the Metadata Catalog according to the specifications of the task table. Once all mandatory products had been selected, it will generate a job order and send this to the Execution Worker to do the actual processing operation.

Thus the error handling of the processing chain S1PRO had been tackled in the S1PRO software differently. It is distinguished between restarting a request (send it again into the original topic) and resubmitting (by invoking the preparation worker again). This is adding some additional complexity, as of course it is not possible to inject the message from the Execution worker simply into the topic for the preparation worker. Instead, you need the original message for that topic when doing a resubmit. This was handled by preserving the original message for the preparation worker in the payload of the message for the execution worker.

# Approaches
Despite the different error scenarios that might occur, it is necessary to have an impact on the cardinality between DLQ and Kafka topics used by the Reference System. The following sections are giving an overview of identified approaches and their benefits.

## DLQ per topic
A possible approach in implementing a DLQ system into the software would be to have for each topic existing in the system a related DLQ that will be used to move invalid messages to. In that approach each topic within the system would be accompanied by a dead letter queue:

![scenario_dlq_topic_based](https://user-images.githubusercontent.com/89203461/155108706-d88c4903-c0ab-4923-bbcf-5490dd018480.png)

***
Pro:
- Automatic configuration using build-in features of SCDF (enableDlq)
- it is clear from where the request is originated from

Con:
- Monitoring will be very complex as lots of topics need to be watched
- As timeliness is organized with topics as well, it would mean having a DLQ for each timeliness as well

## DLQ per chain
A different approach would be not having a dedicated DLQ for each topic, but instead organizing the system in chains. As the Reference System is designed as a modular system that can be deployed by RS Addons and Core Components, all services are organized as chains anyways.

![scenario_dlq_chain_based](https://user-images.githubusercontent.com/89203461/155108742-54b48b29-4e32-4521-b3ec-367167528ffe.png)

***
Pro:
- The amount of topics is decreased significantly
Con:
- Request Repository still needs to be aware of the existence of this topic

## Global DLQ
Instead of having multiple individual DLQs within the system, it would be also possible to have just a single DLQ for all the chains deployed. Each time any system is noticing a problem, the message will be sent to the global DLQ.

This makes the usage of the request repository way easier as it just needs to be aware of a single topic and allowed to restart or resubmit these.

![scenario_dlq_global_based](https://user-images.githubusercontent.com/89203461/155108777-789ee463-5b0f-496c-8095-5791591873f5.png)

***
Pro:
- Just a single DLQ needs to be observed

Con:
- original topic needs to be tracked to allow a restart of a message*

*: SCDF is saving the original topic in the Kafka header "x-original-topic" when it is sending a message to a DLQ

## Use of a dedicated restart-application
One additional approach regarding the restart and resubmit of messages is to disable the retry mechanism of SCDF and have the retries be handled by a dedicated application inside of the SCDF environment.

![demonstration](https://user-images.githubusercontent.com/89203461/155108844-31022a00-c457-463a-99fd-66df303eb0d9.png)

This approach introduces two different kinds of DLQ into the system: The error-channel and the parking-lot. The restart-application is subscribed to the error-channel and contains business logic to handle the restarts of the system. If a message exhausts its retries then it will direct it into the parking-lot. The Request Repository and the operators of the system only have to observe this one Kafka topic. The dynamic routing of the messages will be handled by the router-application which is part of the commonly available SCDF applications.

***
Pro: 
- More flexibility regarding the handling of different types of errors
- If additional traces in cases of retries are wished for, those will be implemented in one central application

Neutral:
- Retried messages will appear multiple times on the original Kafka topics

Con:
- Additional stream definition in the system for error handling
- Additional pods running in the system, dedicated only for error handling

# Demonstration

In a short demonstration, the use cases of the global DLQ and the dedicated restart-application will be shown. For this presentation a simple demo application containing three microservices:

usage-detail-sender: Source, creates a randomly generated object of the type UsageDetail each second and serves it onto one outgoing topic.

usage-cost-processor: Processor, converts incoming UsageDetail objects into UsageCostDetail objects. Throws an error, when the property "data" of the UsageDetail object is greater than 600 to simulate random errors in the system. In case an error is thrown, it will log the header of the incoming message.

usage-cost-logger: Sink, prints incoming UsageCostDetail objects on its standard output. Throws an error, when the "callCost" property of the UsageCostDetail object is smaller than 3 to simulate random errors in the system.
 
The dedicated restart-application is designed to retry each message 3 times, before sending the message to the parking-lot. It will log each retry attempt in its standard output.
 
# Conclusion

Initially, it might sound like a good idea to have multiple DLQs available within the system to store individual or chain specific messages separated from each other. However, you shall not forget that the system environment is quite dynamic in that regard, that e.g. the Request Repository needs to be aware which Kafka topics need to be monitored. An increasing number of DLQs adds therefore an additional layer of complexity to the overall system environment.

Having a global DLQ makes it easier as the system just needs to be aware of a single error topic. Whenever some kind of issue will be noticed, it can forward the message to that topic to raise awareness of an unexpected situation.

This approach had been chosen in S1PRO already as well. The so-called "Request Repository" is an additional infrastructure service that allows the operator easily to restart a message on the subject without requiring him to modify the message on its own. This is especially useful for resubmitting messages in the processing chain where restarting the message is not as simple as adding the message again to the original topic.

All this functionality is already existing in S1PRO and can be reused here again. All other approaches are not giving a benefit that justifies a new approach. Especially as the configuration for having a global DLQ is as easy as letting multiple DLQ be generated automatically.