## Service Task Sets (service task multiplexing)

Some new functionality has been introduced to optimise how the service task implementation
uses NATS consumers. 

The original implementation meant there was a NATS consumer created per service task. This 
meant if there are 1000 service tasks, there will be 1000 NATS consumers which unfortunately 
isn't that scalable.

There is now the ability to group multiple related service tasks and have them all share a single
NATS consumer. This means that if there are 1000 related/grouped service task, they can be
served by 1 NATS consumer.

Use of this new capability is enabled by defining a new, optional field in the service task 
yaml specification called spec.metadata.serviceTaskSetName.

![service task sets](spec_service_task_set.png "service task spec with set")

Setting this field to the same value across multiple service tasks will mean these service tasks will 
share the same NATS consumer which filters subjects based on this pattern

`WORKFLOW.<namespace>.State.Job.Execute.Set.<serviceTaskSetName>.ServiceTask.<taskUid>`

This behaviour is exercised in `TestServiceTaskSet`

Note that leaving out this field will use the old implementation of service tasks (ie NATS consumer 
per service task with originl service task subject pattern).

