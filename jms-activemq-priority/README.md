# JMS Message Priority Example

_This tutorial is also on [codenotfound.com](https://codenotfound.com/blog/jms-activemq-priority/)._

This guide walks you through sending messages with a priority with the plain [Jakarta Messaging](https://jakarta.ee/specifications/messaging/) API (JMS) and [Apache ActiveMQ](https://activemq.apache.org/components/classic/), so that urgent messages overtake the others on a queue. You will also see what the broker and the consumer need for that to work, because by default ActiveMQ ignores the priority.

## What You Will Build

You will build a producer that sends messages with and without a priority, and a consumer that receives them. Tests check the order in which the messages arrive: on a broker that sorts its queues by priority, and on a broker with the default settings.

## What You Need

* About 9 minutes to read
* A favorite text editor or IDE
* A JDK, version 17 or later. The example uses Java 25.
* Nothing else: the Maven wrapper downloads Maven for you, and the tests start their own embedded brokers.

This tutorial builds on the [JMS ActiveMQ Example](../jms-activemq-helloworld/README.md) and the [JMS Point-to-Point Example](../jms-activemq-point-to-point/README.md). If you haven't read them yet, start there.

> [!TIP]
> If you want to learn more about JMS, head over to the [JMS tutorials page](../README.md).

## JMS Message Priority

Every message has a priority in its `JMSPriority` header: a number from 0 (lowest) to 9 (highest). If you don't set one, it is 4. The JMS specification calls 0 to 4 "normal" and 5 to 9 "expedited" priorities, and asks providers to do their best to deliver expedited messages before normal ones.

"Do their best" is the important part: the specification doesn't require a strict order. A message with a high priority can only overtake messages that are still waiting on the broker. Once the broker has pushed messages to a consumer, it can't take them back.

You set the priority when you send:

* `JMSProducer.setPriority(int)` sets it for the messages that the producer sends, as the example below does.
* The classic `MessageProducer` has the same `setPriority(int)` method, and a `send(message, deliveryMode, priority, timeToLive)` method for a single message.

Setting the header on the message itself with `message.setJMSPriority(9)` doesn't work: `send()` overwrites the header with the priority of the producer. A test with ActiveMQ 6.4 confirms it: three messages with `setJMSPriority()` 3, 6 and 9 all arrived with priority 4. The `setJMSPriority()` method is meant for the provider, not for you.

## General Project Overview

Tools used:

* Jakarta Messaging 3.1
* Apache ActiveMQ 6.4
* SLF4J 2.0
* Logback 1.6
* JUnit 6.1
* AssertJ 3.27
* Java 25
* Maven 3.10 (provided by the Maven wrapper)

Our project has the following directory structure:

```text
jms-activemq-priority
├── .mvn/wrapper/maven-wrapper.properties
├── mvnw
├── mvnw.cmd
├── pom.xml
└── src
    ├── main
    │   ├── java/com/codenotfound/jms/priority
    │   │   ├── Consumer.java
    │   │   └── Producer.java
    │   └── resources
    │       └── logback.xml
    └── test/java/com/codenotfound/jms/priority
        ├── EmbeddedBroker.java
        └── PriorityTest.java
```

The `pom.xml` and the `logback.xml` are the same as in the [JMS ActiveMQ Example](../jms-activemq-helloworld/README.md#maven-setup), which explains them.

## The Producer

The `Producer` has two `send()` methods: one that keeps the default priority, and one that sets a priority. `setPriority()` returns the `JMSProducer` itself, so you can chain the `send()` call.

```java
  public void send(String text) {
    context.createProducer().send(queue, text);

    LOGGER.info("sent '{}' with the default priority", text);
  }

  public void send(String text, int priority) {
    // the priority of the producer, 0 (lowest) to 9 (highest), goes into the JMSPriority header
    context.createProducer().setPriority(priority).send(queue, text);

    LOGGER.info("sent '{}' with priority {}", text, priority);
  }
```

## The Consumer

The `Consumer` receives messages until none arrives within the timeout, and returns their texts in the order they arrived. It logs the priority of every message.

```java
  public List<String> receiveAll(Duration timeout) throws JMSException {
    List<String> texts = new ArrayList<>();
    Message message;
    while ((message = consumer.receive(timeout.toMillis())) != null) {
      String text = message.getBody(String.class);
      // the text comes from outside: replace line breaks, so it can't forge log lines
      LOGGER.info("received '{}' with priority {}", text.replaceAll("[\r\n]", "_"),
          message.getJMSPriority());
      texts.add(text);
    }
    return texts;
  }
```

## Make ActiveMQ Respect the Priority

By default, an ActiveMQ queue is first in, first out: it ignores the priority. Two settings change that, one on each side.

**On the broker**, the `prioritizedMessages` destination policy keeps the messages that wait on a queue sorted by priority. In the configuration file of a broker (`conf/activemq.xml`) you add a policy entry:

<!-- readme-check: skip -->
```xml
<destinationPolicy>
  <policyMap>
    <policyEntries>
      <policyEntry queue=">" prioritizedMessages="true" />
    </policyEntries>
  </policyMap>
</destinationPolicy>
```

The embedded broker of the tests does the same in code. Its constructor takes a flag, so the test can start a broker with and one without the policy:

```java
    if (prioritizedMessages) {
      // a policy for all queues (">" is a wildcard): keep the pending messages sorted by priority
      PolicyEntry policy = new PolicyEntry();
      policy.setQueue(">");
      policy.setPrioritizedMessages(true);
      PolicyMap policyMap = new PolicyMap();
      policyMap.setDefaultEntry(policy);
      broker.setDestinationPolicy(policyMap);
    }
```

**On the client**, the `messagePrioritySupported` option of the `ActiveMQConnectionFactory` sorts the messages that the broker already pushed to the consumer: its [prefetch buffer](https://activemq.apache.org/components/classic/documentation/what-is-the-prefetch-limit-for). It is `false` by default in ActiveMQ 6. Turn it on with `connectionFactory.setMessagePrioritySupported(true)`, or on the URL: `tcp://localhost:61616?jms.messagePrioritySupported=true`.

Which one you need depends on whether the consumer is already connected when the messages arrive. These are the orders in which a consumer received three messages that were sent with priority 3, 6 and 9, measured with ActiveMQ 6.4 and a broker that keeps its messages in memory:

| Broker policy | Client option | Consumer connects... | Received |
| --- | --- | --- | --- |
| no | no | before or after the send | 3, 6, 9 |
| yes | no | after the send | 9, 6, 3 |
| yes | no | before the send | 3, 6, 9 |
| no or yes | yes | before or after the send | 9, 6, 3 |

When the consumer is already connected, the broker pushes every message to it right away, so there is nothing left for the broker to sort: only the client option helps. When the messages wait on the queue, the broker policy sorts them. With both settings, you cover both cases. The [ActiveMQ documentation on priority queues](https://activemq.apache.org/components/classic/documentation/how-can-i-support-priority-queues) has more options, for example a lower prefetch limit, so that fewer messages wait in the buffer of a consumer.

> [!NOTE]
> The client option only sorts what is in the buffer at the moment you call `receive()`. In the measurement above, the consumer waited 200 milliseconds before its first `receive()`, so all messages were there. A consumer that is faster than the producer gets every message as soon as it arrives, and then priority makes no difference at all.

## Testing the Priority

`PriorityTest` starts two embedded brokers: one with the priority policy and one with the default settings. In every test, the producer sends all messages before the consumer connects, so they wait on the queue and the order only depends on the broker.

Messages with the same priority keep the order in which they were sent:

```java
  @Test
  void samePriorityIsFirstInFirstOut() throws JMSException {
    ConnectionFactory connectionFactory = PRIORITY_BROKER.connectionFactory();
    try (Producer producer = new Producer(connectionFactory, "samepriority.q")) {
      producer.send("message 1");
      producer.send("message 2");
      producer.send("message 3");
    }

    try (Consumer consumer = new Consumer(connectionFactory, "samepriority.q")) {
      assertThat(consumer.receiveAll(TIMEOUT))
          .containsExactly("message 1", "message 2", "message 3");
    }
  }
```

On the broker with the policy, the cancellation with priority 9 overtakes the orders, and the stock report with priority 1 comes last. The two orders, both with the default priority 4, stay in the order they were sent:

```java
  @Test
  void higherPriorityFirst() throws JMSException {
    ConnectionFactory connectionFactory = PRIORITY_BROKER.connectionFactory();
    try (Producer producer = new Producer(connectionFactory, "priority.q")) {
      producer.send("stock report", 1);
      producer.send("order 1");
      producer.send("cancel order 1", 9);
      producer.send("order 2");
    }

    try (Consumer consumer = new Consumer(connectionFactory, "priority.q")) {
      assertThat(consumer.receiveAll(TIMEOUT))
          .containsExactly("cancel order 1", "order 1", "order 2", "stock report");
    }
  }
```

The same messages on the broker with the default settings arrive in the order they were sent, priority or not:

```java
  @Test
  void priorityIsIgnoredWithoutBrokerSupport() throws JMSException {
    ConnectionFactory connectionFactory = DEFAULT_BROKER.connectionFactory();
    try (Producer producer = new Producer(connectionFactory, "priority.q")) {
      producer.send("stock report", 1);
      producer.send("order 1");
      producer.send("cancel order 1", 9);
      producer.send("order 2");
    }

    try (Consumer consumer = new Consumer(connectionFactory, "priority.q")) {
      assertThat(consumer.receiveAll(TIMEOUT))
          .containsExactly("stock report", "order 1", "cancel order 1", "order 2");
    }
  }
```

The tests don't cover a consumer that is connected before the messages arrive: then the order depends on how fast the broker pushes the messages compared with how fast the consumer receives them, and such a test would need a `Thread.sleep()` to be reliable. The table above shows what happens.

Run the tests with the Maven wrapper:

```shell
./mvnw test
```

```text
[INFO] -------------------------------------------------------
[INFO]  T E S T S
[INFO] -------------------------------------------------------
[INFO] Running com.codenotfound.jms.priority.PriorityTest
20:23:19.319 INFO  [main] c.codenotfound.jms.priority.Producer - sent 'stock report' with priority 1
20:23:19.327 INFO  [main] c.codenotfound.jms.priority.Producer - sent 'order 1' with the default priority
20:23:19.329 INFO  [main] c.codenotfound.jms.priority.Producer - sent 'cancel order 1' with priority 9
20:23:19.331 INFO  [main] c.codenotfound.jms.priority.Producer - sent 'order 2' with the default priority
20:23:19.343 INFO  [main] c.codenotfound.jms.priority.Consumer - received 'cancel order 1' with priority 9
20:23:19.344 INFO  [main] c.codenotfound.jms.priority.Consumer - received 'order 1' with priority 4
20:23:19.345 INFO  [main] c.codenotfound.jms.priority.Consumer - received 'order 2' with priority 4
20:23:19.345 INFO  [main] c.codenotfound.jms.priority.Consumer - received 'stock report' with priority 1
20:23:19.891 INFO  [main] c.codenotfound.jms.priority.Producer - sent 'message 1' with the default priority
20:23:19.892 INFO  [main] c.codenotfound.jms.priority.Producer - sent 'message 2' with the default priority
20:23:19.893 INFO  [main] c.codenotfound.jms.priority.Producer - sent 'message 3' with the default priority
20:23:19.898 INFO  [main] c.codenotfound.jms.priority.Consumer - received 'message 1' with priority 4
20:23:19.899 INFO  [main] c.codenotfound.jms.priority.Consumer - received 'message 2' with priority 4
20:23:19.899 INFO  [main] c.codenotfound.jms.priority.Consumer - received 'message 3' with priority 4
20:23:20.408 INFO  [main] c.codenotfound.jms.priority.Producer - sent 'stock report' with priority 1
20:23:20.410 INFO  [main] c.codenotfound.jms.priority.Producer - sent 'order 1' with the default priority
20:23:20.411 INFO  [main] c.codenotfound.jms.priority.Producer - sent 'cancel order 1' with priority 9
20:23:20.412 INFO  [main] c.codenotfound.jms.priority.Producer - sent 'order 2' with the default priority
20:23:20.416 INFO  [main] c.codenotfound.jms.priority.Consumer - received 'stock report' with priority 1
20:23:20.417 INFO  [main] c.codenotfound.jms.priority.Consumer - received 'order 1' with priority 4
20:23:20.418 INFO  [main] c.codenotfound.jms.priority.Consumer - received 'cancel order 1' with priority 9
20:23:20.418 INFO  [main] c.codenotfound.jms.priority.Consumer - received 'order 2' with priority 4
[INFO] Tests run: 3, Failures: 0, Errors: 0, Skipped: 0, Time elapsed: 2.039 s -- in com.codenotfound.jms.priority.PriorityTest
[INFO]
[INFO] Results:
[INFO]
[INFO] Tests run: 3, Failures: 0, Errors: 0, Skipped: 0
[INFO]
[INFO] ------------------------------------------------------------------------
[INFO] BUILD SUCCESS
```

In this tutorial you learned how to give a message a priority, why `setJMSPriority()` on the message has no effect, and which ActiveMQ settings make a queue deliver important messages first.

This is the last tutorial of the learning path. Back to the [JMS tutorials page](../README.md), or see how [Spring JMS](https://github.com/code-not-found/spring-jms) takes care of the connections and listener threads for you.

If you found this sample useful or have a question you would like to ask, [open an issue or start a discussion on GitHub](https://github.com/code-not-found/jms/issues).
