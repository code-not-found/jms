# JMS Point-to-Point Example

_This tutorial is also on [codenotfound.com](https://codenotfound.com/blog/jms-activemq-point-to-point/)._

This guide walks you through point-to-point messaging with the plain [Jakarta Messaging](https://jakarta.ee/specifications/messaging/) API (JMS) and [Apache ActiveMQ](https://activemq.apache.org/components/classic/): you send messages to a queue, and see what makes a queue a queue.

## What You Will Build

You will build a producer that sends names to a queue and a consumer that turns them into greetings, and that decides itself when it acknowledges a message. Tests show the three properties of a queue: every message goes to one consumer, a message waits for a consumer that isn't there yet, and a message that is not acknowledged comes back.

## What You Need

* About 9 minutes to read
* A favorite text editor or IDE
* A JDK, version 17 or later. The example uses Java 25.
* Nothing else: the Maven wrapper downloads Maven for you, and the tests start their own embedded broker.

This tutorial builds on the [JMS ActiveMQ Example](../jms-activemq-helloworld/README.md). If you haven't read it yet, start there: it explains the JMS API, the project setup and the embedded broker of the tests.

> [!TIP]
> If you want to learn more about JMS, head over to the [JMS tutorials page](../README.md).

## Point-to-Point Messaging

In point-to-point messaging a producer sends messages to a queue, and consumers take them off the queue:

```mermaid
flowchart TD
    P[Producer] -->|message 1, 2, 3| Q[(Queue)]
    Q -->|message 1 and 3| C1[Consumer 1]
    Q -->|message 2| C2[Consumer 2]
```

A queue has these properties:

* **Each message has only one consumer.** Several consumers can read from the same queue, but every message goes to just one of them. That spreads the work over the consumers.
* **No timing dependencies.** The queue keeps a message until a consumer takes it, so the consumer doesn't have to run when the message is sent.
* **The consumer acknowledges the message.** The broker only removes a message from the queue when the consumer confirms that it processed it. If the consumer goes away without that confirmation, another consumer gets the message.

The [publish/subscribe tutorial](../jms-activemq-publish-subscribe/README.md) shows the other model, topics, where every subscriber gets a copy.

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
jms-activemq-point-to-point
├── .mvn/wrapper/maven-wrapper.properties
├── mvnw
├── mvnw.cmd
├── pom.xml
└── src
    ├── main
    │   ├── java/com/codenotfound/jms/ptp
    │   │   ├── Consumer.java
    │   │   └── Producer.java
    │   └── resources
    │       └── logback.xml
    └── test/java/com/codenotfound/jms/ptp
        ├── EmbeddedBroker.java
        └── PointToPointTest.java
```

The `pom.xml`, the `logback.xml` and the `EmbeddedBroker` test extension are the same as in the [JMS ActiveMQ Example](../jms-activemq-helloworld/README.md#maven-setup), which explains them.

## The Producer

The `Producer` is the one of the Hello World example: it sends the name as a `TextMessage` to the queue.

```java
  public Producer(ConnectionFactory connectionFactory, String queueName) {
    context = connectionFactory.createContext();
    queue = context.createQueue(queueName);
  }

  public void sendName(String firstName, String lastName) {
    String text = firstName + " " + lastName;
    context.createProducer().send(queue, text);

    LOGGER.info("sent message with text='{}'", text);
  }
```

## The Consumer

The `Consumer` gets a name, so you can tell the consumers apart in the log. The important difference with the Hello World consumer is the session mode: the `JMSContext` is created with `CLIENT_ACKNOWLEDGE`. In that mode the session doesn't acknowledge a message when you receive it. You do that yourself with `context.acknowledge()`, once the message is processed. The `acknowledge` parameter lets the tests skip it, to simulate a consumer that crashes halfway.

```java
package com.codenotfound.jms.ptp;

import java.time.Duration;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import jakarta.jms.ConnectionFactory;
import jakarta.jms.JMSConsumer;
import jakarta.jms.JMSContext;
import jakarta.jms.JMSException;
import jakarta.jms.Message;

public class Consumer implements AutoCloseable {

  private static final Logger LOGGER = LoggerFactory.getLogger(Consumer.class);

  static final String NO_GREETING = "no greeting";

  private final String name;
  private final JMSContext context;
  private final JMSConsumer consumer;

  public Consumer(String name, ConnectionFactory connectionFactory, String queueName) {
    this.name = name;
    // CLIENT_ACKNOWLEDGE: a message stays ours until we acknowledge it
    context = connectionFactory.createContext(JMSContext.CLIENT_ACKNOWLEDGE);
    consumer = context.createConsumer(context.createQueue(queueName));
  }

  public String getGreeting(Duration timeout, boolean acknowledge) throws JMSException {
    Message message = consumer.receive(timeout.toMillis());
    if (message == null) {
      LOGGER.info("{}: no message received", name);
      return NO_GREETING;
    }

    String text = message.getBody(String.class);
    // the text comes from outside: replace line breaks, so it can't forge log lines
    LOGGER.info("{}: received message with text='{}', redelivered={}", name,
        text.replaceAll("[\r\n]", "_"), message.getJMSRedelivered());

    if (acknowledge) {
      // tells the broker that we processed the message: it removes it from the queue
      context.acknowledge();
    }
    return "Hello " + text + "!";
  }

  @Override
  public void close() {
    context.close();
  }
}
```

This time the consumer uses `receive()`, which returns the whole `Message` instead of only the body. `getBody(String.class)` gets the text, and `getJMSRedelivered()` tells whether the broker delivered this message before. The `Message` methods still throw the checked `JMSException`, hence the `throws` clause. As in the [Hello World example](../jms-activemq-helloworld/README.md#receive-a-message), the consumer replaces line breaks in the text before it logs it.

`context.acknowledge()` acknowledges all messages the session received so far, not just the last one. The other session modes are:

| Mode | When is a message acknowledged? |
| --- | --- |
| `AUTO_ACKNOWLEDGE` (the default) | Automatically, when `receive()` returns it |
| `CLIENT_ACKNOWLEDGE` | When you call `acknowledge()` |
| `DUPS_OK_ACKNOWLEDGE` | Automatically, but lazily: after a crash, a message can be delivered twice |
| `SESSION_TRANSACTED` | When you call `commit()`; `rollback()` makes the broker deliver the messages again |

## Testing the Queue

`PointToPointTest` starts an embedded broker and has one test for every property of a queue. Each test uses its own queue, so they don't see each other's messages.

The first test is the plain send and receive of the Hello World example:

```java
  @Test
  void getGreeting() throws JMSException {
    try (Producer producer = new Producer(BROKER.connectionFactory(), "pointtopoint.q");
        Consumer consumer = new Consumer("consumer", BROKER.connectionFactory(), "pointtopoint.q")) {
      producer.sendName("Frodo", "Baggins");

      assertThat(consumer.getGreeting(TIMEOUT, true)).isEqualTo("Hello Frodo Baggins!");
    }
  }
```

### Each Message Has Only One Consumer

Two consumers read from the same queue, and the producer sends three names. Each consumer then receives until the queue is empty. Together, they must have received every name exactly once:

```java
  @Test
  void eachMessageHasOnlyOneConsumer() throws JMSException {
    String queue = "onlyoneconsumer.q";
    try (Producer producer = new Producer(BROKER.connectionFactory(), queue);
        Consumer consumer1 = new Consumer("consumer1", BROKER.connectionFactory(), queue);
        Consumer consumer2 = new Consumer("consumer2", BROKER.connectionFactory(), queue)) {
      producer.sendName("Legolas", "Greenleaf");
      producer.sendName("Gimli", "son of Gloin");
      producer.sendName("Aragorn", "son of Arathorn");

      List<String> greetings = new ArrayList<>();
      greetings.addAll(receiveAll(consumer1));
      greetings.addAll(receiveAll(consumer2));

      // every message arrives exactly once, no matter which consumer got it
      assertThat(greetings).containsExactlyInAnyOrder("Hello Legolas Greenleaf!",
          "Hello Gimli son of Gloin!", "Hello Aragorn son of Arathorn!");
    }
  }
```

The test doesn't check which consumer gets which message, because you can't count on that. ActiveMQ doesn't wait for a consumer to call `receive()`: it pushes messages to the consumers ahead of time, up to the [prefetch limit](https://activemq.apache.org/components/classic/documentation/what-is-the-prefetch-limit-for) (1000 messages for a queue). In the test run below, ActiveMQ took turns: consumer 1 got the first and the third message, consumer 2 the second one.

> [!NOTE]
> A prefetched message waits in the buffer of its consumer, even when another consumer is idle. With slow consumers, set a lower limit on the connection URL, for example `tcp://localhost:61616?jms.prefetchPolicy.queuePrefetch=1`, so that the work spreads more evenly.

### No Timing Dependencies

The producer sends a message and closes. Only then the consumer connects, and it still receives the message: the queue kept it.

```java
  @Test
  void noTimingDependencies() throws JMSException {
    String queue = "notimingdependencies.q";
    try (Producer producer = new Producer(BROKER.connectionFactory(), queue)) {
      producer.sendName("Samwise", "Gamgee");
    }

    // the consumer didn't exist when the message was sent: the queue kept it
    try (Consumer consumer = new Consumer("consumer", BROKER.connectionFactory(), queue)) {
      assertThat(consumer.getGreeting(TIMEOUT, true)).isEqualTo("Hello Samwise Gamgee!");
    }
  }
```

The embedded broker of the tests keeps its messages in memory. A real broker stores persistent messages, the default delivery mode, on disk, so they even survive a restart of the broker.

### An Unacknowledged Message Comes Back

Consumer 1 receives a message, but doesn't acknowledge it. As long as consumer 1 is connected, the message is reserved for it: consumer 2, which connects next, gets nothing. Then consumer 1 closes without an acknowledgement, as if it crashed, and the broker delivers the message again, now to consumer 2:

```java
  @Test
  void unacknowledgedMessageIsRedelivered() throws JMSException {
    String queue = "acknowledgeprocessing.q";
    try (Producer producer = new Producer(BROKER.connectionFactory(), queue)) {
      producer.sendName("Gandalf", "the Grey");
    }

    try (Consumer consumer1 = new Consumer("consumer1", BROKER.connectionFactory(), queue)) {
      // consumer 1 receives the message, but doesn't acknowledge it
      assertThat(consumer1.getGreeting(TIMEOUT, false)).isEqualTo("Hello Gandalf the Grey!");

      try (Consumer consumer2 = new Consumer("consumer2", BROKER.connectionFactory(), queue)) {
        // as long as consumer 1 is connected, the message is reserved for it
        assertThat(consumer2.getGreeting(TIMEOUT, true)).isEqualTo("no greeting");

        // consumer 1 goes away without an acknowledgement: the broker delivers the message again
        consumer1.close();
        assertThat(consumer2.getGreeting(TIMEOUT, true)).isEqualTo("Hello Gandalf the Grey!");
      }
    }
  }
```

The log shows that consumer 2 receives the message with `redelivered=true`. A consumer can use that flag to check whether it already did (part of) the work for a message, for example after a crash.

Run the tests with the Maven wrapper:

```shell
./mvnw test
```

```text
[INFO] -------------------------------------------------------
[INFO]  T E S T S
[INFO] -------------------------------------------------------
[INFO] Running com.codenotfound.jms.ptp.PointToPointTest
20:12:19.399 INFO  [main] com.codenotfound.jms.ptp.Producer - sent message with text='Frodo Baggins'
20:12:19.412 INFO  [main] com.codenotfound.jms.ptp.Consumer - consumer: received message with text='Frodo Baggins', redelivered=false
20:12:19.465 INFO  [main] com.codenotfound.jms.ptp.Producer - sent message with text='Gandalf the Grey'
20:12:19.470 INFO  [main] com.codenotfound.jms.ptp.Consumer - consumer1: received message with text='Gandalf the Grey', redelivered=false
20:12:20.474 INFO  [main] com.codenotfound.jms.ptp.Consumer - consumer2: no message received
20:12:20.477 INFO  [main] com.codenotfound.jms.ptp.Consumer - consumer2: received message with text='Gandalf the Grey', redelivered=true
20:12:20.488 INFO  [main] com.codenotfound.jms.ptp.Producer - sent message with text='Legolas Greenleaf'
20:12:20.489 INFO  [main] com.codenotfound.jms.ptp.Producer - sent message with text='Gimli son of Gloin'
20:12:20.489 INFO  [main] com.codenotfound.jms.ptp.Producer - sent message with text='Aragorn son of Arathorn'
20:12:20.490 INFO  [main] com.codenotfound.jms.ptp.Consumer - consumer1: received message with text='Legolas Greenleaf', redelivered=false
20:12:20.490 INFO  [main] com.codenotfound.jms.ptp.Consumer - consumer1: received message with text='Aragorn son of Arathorn', redelivered=false
20:12:21.491 INFO  [main] com.codenotfound.jms.ptp.Consumer - consumer1: no message received
20:12:21.491 INFO  [main] com.codenotfound.jms.ptp.Consumer - consumer2: received message with text='Gimli son of Gloin', redelivered=false
20:12:22.492 INFO  [main] com.codenotfound.jms.ptp.Consumer - consumer2: no message received
20:12:22.505 INFO  [main] com.codenotfound.jms.ptp.Producer - sent message with text='Samwise Gamgee'
20:12:22.508 INFO  [main] com.codenotfound.jms.ptp.Consumer - consumer: received message with text='Samwise Gamgee', redelivered=false
[INFO] Tests run: 4, Failures: 0, Errors: 0, Skipped: 0, Time elapsed: 3.556 s -- in com.codenotfound.jms.ptp.PointToPointTest
[INFO]
[INFO] Results:
[INFO]
[INFO] Tests run: 4, Failures: 0, Errors: 0, Skipped: 0
[INFO]
[INFO] ------------------------------------------------------------------------
[INFO] BUILD SUCCESS
```

JUnit doesn't run the tests in the order of the source file, but each test uses its own queue, so the order doesn't matter.

In this tutorial you learned what makes a queue a queue: one consumer per message, no timing dependencies, and acknowledgements that make the broker deliver a message again when a consumer fails.

Next, send a message to every subscriber at once in the [JMS Publish/Subscribe Example](../jms-activemq-publish-subscribe/README.md).

If you found this sample useful or have a question you would like to ask, [open an issue or start a discussion on GitHub](https://github.com/code-not-found/jms/issues).
