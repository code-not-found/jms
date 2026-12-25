# JMS Publish/Subscribe Example

_This tutorial is also on [codenotfound.com](https://codenotfound.com/blog/jms-activemq-publish-subscribe/)._

This guide walks you through publish/subscribe messaging with the plain [Jakarta Messaging](https://jakarta.ee/specifications/messaging/) API (JMS) and [Apache ActiveMQ](https://activemq.apache.org/components/classic/): you publish a message to a topic, and every subscriber gets a copy. You will also see how a durable subscription keeps the messages for a subscriber that is away.

## What You Will Build

You will build a publisher that sends names to a topic, a subscriber that turns them into greetings, and a durable subscriber that doesn't miss a message when it disconnects. Tests show that every subscriber receives every message, that a normal subscriber misses what is published while it is away, and that a durable subscriber doesn't.

## What You Need

* About 8 minutes to read
* A favorite text editor or IDE
* A JDK, version 17 or later. The example uses Java 25.
* Nothing else: the Maven wrapper downloads Maven for you, and the tests start their own embedded broker.

This tutorial builds on the [JMS ActiveMQ Example](../jms-activemq-helloworld/README.md) and the [JMS Point-to-Point Example](../jms-activemq-point-to-point/README.md). If you haven't read them yet, start there.

> [!TIP]
> If you want to learn more about JMS, head over to the [JMS tutorials page](../README.md).

## Publish/Subscribe Messaging

In publish/subscribe messaging a publisher sends messages to a topic, and the topic delivers a copy to every subscriber:

```mermaid
flowchart TD
    P[Publisher] -->|message| T[(Topic)]
    T -->|copy| S1[Subscriber 1]
    T -->|copy| S2[Subscriber 2]
    T -->|copy| S3[Subscriber 3]
```

Compared with a [queue](../jms-activemq-point-to-point/README.md):

| | Queue | Topic |
| --- | --- | --- |
| Who receives a message? | One consumer, even when several listen to the queue | Every subscriber of the topic |
| What if nobody listens? | The message waits on the queue | The message is lost, unless a durable subscription keeps it |
| Typical use | Hand out work: each order is processed once | Spread news: every service that is interested hears about the order |

So publishers and subscribers have a timing dependency: a subscriber only receives the messages published while it is subscribed. A **durable subscription** relaxes that. The broker keeps the messages for a durable subscription while its subscriber is away, as a queue would, and delivers them when it comes back.

The names in these tutorials end in `.q` for a queue and `.t` for a topic, but that is only a convention: the broker doesn't look at the name.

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
jms-activemq-publish-subscribe
├── .mvn/wrapper/maven-wrapper.properties
├── mvnw
├── mvnw.cmd
├── pom.xml
└── src
    ├── main
    │   ├── java/com/codenotfound/jms/pubsub
    │   │   ├── DurableSubscriber.java
    │   │   ├── Publisher.java
    │   │   └── Subscriber.java
    │   └── resources
    │       └── logback.xml
    └── test/java/com/codenotfound/jms/pubsub
        ├── EmbeddedBroker.java
        └── PublishSubscribeTest.java
```

The `pom.xml`, the `logback.xml` and the `EmbeddedBroker` test extension are the same as in the [JMS ActiveMQ Example](../jms-activemq-helloworld/README.md#maven-setup), which explains them.

## The Publisher

The `Publisher` is the producer of the Hello World example, with a `Topic` instead of a `Queue`. A `JMSProducer` sends to any kind of destination in the same way:

```java
  public Publisher(ConnectionFactory connectionFactory, String topicName) {
    context = connectionFactory.createContext();
    topic = context.createTopic(topicName);
  }

  public void sendName(String firstName, String lastName) {
    String text = firstName + " " + lastName;
    context.createProducer().send(topic, text);

    LOGGER.info("published message with text='{}'", text);
  }
```

## The Subscriber

A consumer on a topic is a subscriber. When you create it, the broker creates a subscription for it, and from then on puts a copy of every message published to the topic in that subscription. When you close the consumer, the subscription and the messages that the subscriber didn't receive yet are gone.

```java
package com.codenotfound.jms.pubsub;

import java.time.Duration;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import jakarta.jms.ConnectionFactory;
import jakarta.jms.JMSConsumer;
import jakarta.jms.JMSContext;

public class Subscriber implements AutoCloseable {

  private static final Logger LOGGER = LoggerFactory.getLogger(Subscriber.class);

  static final String NO_GREETING = "no greeting";

  private final String name;
  private final JMSContext context;
  private final JMSConsumer consumer;

  public Subscriber(String name, ConnectionFactory connectionFactory, String topicName) {
    this.name = name;
    context = connectionFactory.createContext();
    // a consumer on a topic creates a subscription that lasts as long as the consumer
    consumer = context.createConsumer(context.createTopic(topicName));
  }

  public String getGreeting(Duration timeout) {
    return greeting(name, consumer.receiveBody(String.class, timeout.toMillis()));
  }

  static String greeting(String subscriber, String text) {
    String greeting = text == null ? NO_GREETING : "Hello " + text + "!";
    // the text comes from outside: replace line breaks, so it can't forge log lines
    LOGGER.info("{}: greeting='{}'", subscriber, greeting.replaceAll("[\r\n]", "_"));
    return greeting;
  }

  @Override
  public void close() {
    context.close();
  }
}
```

The `greeting()` method turns the received text into a greeting and logs it. The durable subscriber below uses it too.

## The Durable Subscriber

A durable subscription outlives its consumer. The broker identifies it by two names:

* the **client ID** of the connection, set with `setClientID()`. Only one connection at a time can use a client ID.
* the **subscription name**, passed to `createDurableConsumer()`.

`createDurableConsumer()` creates the subscription the first time. When a consumer with the same client ID and subscription name comes back, it reconnects to the existing subscription and receives the messages that the broker kept in the meantime.

```java
package com.codenotfound.jms.pubsub;

import java.time.Duration;

import jakarta.jms.ConnectionFactory;
import jakarta.jms.JMSConsumer;
import jakarta.jms.JMSContext;

public class DurableSubscriber implements AutoCloseable {

  private final String clientId;
  private final String subscriptionName;
  private final JMSContext context;
  private final JMSConsumer consumer;

  public DurableSubscriber(ConnectionFactory connectionFactory, String clientId, String topicName,
      String subscriptionName) {
    this.clientId = clientId;
    this.subscriptionName = subscriptionName;
    context = connectionFactory.createContext();
    // the client ID and the subscription name together identify the durable subscription
    context.setClientID(clientId);
    // creates the subscription, or reconnects to it if it already exists
    consumer = context.createDurableConsumer(context.createTopic(topicName), subscriptionName);
  }

  public String getGreeting(Duration timeout) {
    return Subscriber.greeting(clientId, consumer.receiveBody(String.class, timeout.toMillis()));
  }

  /**
   * Deletes the subscription: the broker stops keeping messages for it.
   */
  public void unsubscribe() {
    // a subscription can only be deleted when no consumer uses it
    consumer.close();
    context.unsubscribe(subscriptionName);
  }

  /**
   * Disconnects, but keeps the subscription: the broker keeps the messages until we come back.
   */
  @Override
  public void close() {
    context.close();
  }
}
```

Closing a durable subscriber is not the same as unsubscribing. `close()` only disconnects: the broker keeps collecting messages for the subscription, also when the subscriber never comes back. Call `unsubscribe()` when you no longer need the subscription, otherwise the messages pile up on the broker.

These are the errors you get when you use it wrong (checked with ActiveMQ 6.4):

| Mistake | Exception |
| --- | --- |
| `createDurableConsumer()` without a client ID | `IllegalStateRuntimeException`: "You cannot create a durable subscriber without specifying a unique clientID on a Connection" |
| Two connections with the same client ID | `InvalidClientIDRuntimeException`: "Broker: localhost - Client: audit already connected from tcp://..." |
| `unsubscribe()` while a consumer uses the subscription | `JMSRuntimeException`: "Durable consumer is in use" |

> [!NOTE]
> JMS 2.0 also added shared subscriptions (`createSharedConsumer()` and `createSharedDurableConsumer()`), where several consumers split the messages of one subscription and no client ID is needed. ActiveMQ Classic 6.4 doesn't support them: both methods throw an `UnsupportedOperationException`. [Apache Artemis](https://artemis.apache.org/) does support them.

## Testing the Topic

`PublishSubscribeTest` starts an embedded broker and uses a different topic in each test.

### Every Subscriber Gets a Copy

Two subscribers listen to the same topic. The publisher sends one message, and both subscribers receive it:

```java
  @Test
  void everySubscriberGetsACopy() {
    String topic = "multiplesubscribers.t";
    try (Publisher publisher = new Publisher(BROKER.connectionFactory(), topic);
        Subscriber subscriber1 = new Subscriber("subscriber1", BROKER.connectionFactory(), topic);
        Subscriber subscriber2 = new Subscriber("subscriber2", BROKER.connectionFactory(), topic)) {
      publisher.sendName("Peregrin", "Took");

      assertThat(subscriber1.getGreeting(TIMEOUT)).isEqualTo("Hello Peregrin Took!");
      assertThat(subscriber2.getGreeting(TIMEOUT)).isEqualTo("Hello Peregrin Took!");
    }
  }
```

### A Subscriber Misses Messages While Away

Subscriber 1 is subscribed from the start. The publisher sends a first message, then subscriber 2 subscribes, and the publisher sends a second message. Subscriber 1 receives both, subscriber 2 only the second one: the first message was published before its subscription existed.

```java
  @Test
  void subscriberMissesMessagesWhileAway() {
    String topic = "nondurable.t";
    try (Publisher publisher = new Publisher(BROKER.connectionFactory(), topic);
        Subscriber subscriber1 = new Subscriber("subscriber1", BROKER.connectionFactory(), topic)) {
      // subscriber 2 isn't there yet
      publisher.sendName("Bilbo", "Baggins");

      try (Subscriber subscriber2 = new Subscriber("subscriber2", BROKER.connectionFactory(), topic)) {
        publisher.sendName("Frodo", "Baggins");

        assertThat(subscriber1.getGreeting(TIMEOUT)).isEqualTo("Hello Bilbo Baggins!");
        assertThat(subscriber1.getGreeting(TIMEOUT)).isEqualTo("Hello Frodo Baggins!");

        // subscriber 2 only gets the message published after it subscribed
        assertThat(subscriber2.getGreeting(TIMEOUT)).isEqualTo("Hello Frodo Baggins!");
        assertThat(subscriber2.getGreeting(TIMEOUT)).isEqualTo("no greeting");
      }
    }
  }
```

### A Durable Subscription Keeps Messages While Away

The `audit` subscriber subscribes once and goes away without unsubscribing. While it is gone, the publisher sends a message. When the subscriber comes back with the same client ID and subscription name, the message is waiting for it. At the end, the test deletes the subscription, so that the broker stops keeping messages for it.

```java
  @Test
  void durableSubscriptionKeepsMessagesWhileAway() {
    String topic = "durable.t";
    try (Publisher publisher = new Publisher(BROKER.connectionFactory(), topic)) {
      // subscribe once, then go away without unsubscribing
      new DurableSubscriber(BROKER.connectionFactory(), "audit", topic, "audit-subscription")
          .close();

      publisher.sendName("Meriadoc", "Brandybuck");

      // come back with the same client ID and subscription name
      DurableSubscriber subscriber =
          new DurableSubscriber(BROKER.connectionFactory(), "audit", topic, "audit-subscription");
      try (subscriber) {
        assertThat(subscriber.getGreeting(TIMEOUT)).isEqualTo("Hello Meriadoc Brandybuck!");
        assertThat(subscriber.getGreeting(TIMEOUT)).isEqualTo("no greeting");

        subscriber.unsubscribe();
      }
    }
  }
```

Run the tests with the Maven wrapper:

```shell
./mvnw test
```

```text
[INFO] -------------------------------------------------------
[INFO]  T E S T S
[INFO] -------------------------------------------------------
[INFO] Running com.codenotfound.jms.pubsub.PublishSubscribeTest
20:15:13.410 INFO  [main] c.codenotfound.jms.pubsub.Publisher - published message with text='Bilbo Baggins'
20:15:13.423 INFO  [main] c.codenotfound.jms.pubsub.Publisher - published message with text='Frodo Baggins'
20:15:13.425 INFO  [main] c.codenotfound.jms.pubsub.Subscriber - subscriber1: greeting='Hello Bilbo Baggins!'
20:15:13.456 INFO  [main] c.codenotfound.jms.pubsub.Subscriber - subscriber1: greeting='Hello Frodo Baggins!'
20:15:13.457 INFO  [main] c.codenotfound.jms.pubsub.Subscriber - subscriber2: greeting='Hello Frodo Baggins!'
20:15:14.458 INFO  [main] c.codenotfound.jms.pubsub.Subscriber - subscriber2: greeting='no greeting'
20:15:14.489 INFO  [main] c.codenotfound.jms.pubsub.Publisher - published message with text='Meriadoc Brandybuck'
20:15:14.493 INFO  [main] c.codenotfound.jms.pubsub.Subscriber - audit: greeting='Hello Meriadoc Brandybuck!'
20:15:15.494 INFO  [main] c.codenotfound.jms.pubsub.Subscriber - audit: greeting='no greeting'
20:15:15.508 INFO  [main] c.codenotfound.jms.pubsub.Publisher - published message with text='Peregrin Took'
20:15:15.509 INFO  [main] c.codenotfound.jms.pubsub.Subscriber - subscriber1: greeting='Hello Peregrin Took!'
20:15:15.510 INFO  [main] c.codenotfound.jms.pubsub.Subscriber - subscriber2: greeting='Hello Peregrin Took!'
[INFO] Tests run: 3, Failures: 0, Errors: 0, Skipped: 0, Time elapsed: 2.560 s -- in com.codenotfound.jms.pubsub.PublishSubscribeTest
[INFO]
[INFO] Results:
[INFO]
[INFO] Tests run: 3, Failures: 0, Errors: 0, Skipped: 0
[INFO]
[INFO] ------------------------------------------------------------------------
[INFO] BUILD SUCCESS
```

In this tutorial you learned how a topic delivers a copy of every message to every subscriber, why a subscriber misses the messages published while it is away, and how a durable subscription prevents that.

Next, send more than text: find out how to send a Java object in the [JMS Message Types Example](../jms-activemq-message-types/README.md).

If you found this sample useful or have a question you would like to ask, [open an issue or start a discussion on GitHub](https://github.com/code-not-found/jms/issues).
