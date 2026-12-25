# JMS Message Types Example

_This tutorial is also on [codenotfound.com](https://codenotfound.com/blog/jms-activemq-message-types/)._

This guide walks you through sending a Java object, instead of a `String`, with the plain [Jakarta Messaging](https://jakarta.ee/specifications/messaging/) API (JMS) and [Apache ActiveMQ](https://activemq.apache.org/components/classic/). A reader asked how to send an `InstructionMessage` object ([issue #1](https://github.com/code-not-found/jms/issues/1)): you will send one in three ways, and learn which one to pick.

## What You Will Build

You will build a sender that sends an `Instruction` record as an `ObjectMessage`, as a `MapMessage` and as JSON in a `TextMessage`, and a receiver that turns each of them back into an `Instruction`. Tests check every format, show why ActiveMQ refuses an `ObjectMessage` of a class it doesn't trust, and select messages on a property.

## What You Need

* About 12 minutes to read
* A favorite text editor or IDE
* A JDK, version 21 or later: the receiver uses a `switch` with type patterns. The example uses Java 25.
* Nothing else: the Maven wrapper downloads Maven for you, and the tests start their own embedded broker.

This tutorial builds on the [JMS ActiveMQ Example](../jms-activemq-helloworld/README.md). If you haven't read it yet, start there: it explains the JMS API, the project setup and the embedded broker of the tests.

> [!TIP]
> If you want to learn more about JMS, head over to the [JMS tutorials page](../README.md).

## The Structure of a JMS Message

A JMS message has three parts:

```mermaid
flowchart TD
    M[JMS message] --> H[Headers: set by JMS or the provider, such as JMSMessageID and JMSPriority]
    M --> P[Properties: name-value pairs that you add]
    M --> B[Body: the content, in one of five types]
```

**Headers** are fields that every message has. Most of them are set when you send the message:

| Header | Set by | Contains |
| --- | --- | --- |
| `JMSDestination` | `send()` | The queue or topic the message was sent to |
| `JMSDeliveryMode` | `send()` | `PERSISTENT` (the default: the broker stores the message, so it survives a crash) or `NON_PERSISTENT` |
| `JMSExpiration` | `send()` | When the message expires, or 0 if it never does (the default) |
| `JMSPriority` | `send()` | The priority, 0 to 9; see the [priority tutorial](../jms-activemq-priority/README.md) |
| `JMSMessageID` | `send()` | A unique ID that starts with `ID:` |
| `JMSTimestamp` | `send()` | The time the message was handed to the provider |
| `JMSDeliveryTime` | `send()` | The earliest time the message may be delivered (JMS 2.0) |
| `JMSCorrelationID` | You | Links a message to another one, such as a reply to its request |
| `JMSReplyTo` | You | Where to send a reply |
| `JMSType` | You | A type name for the message, if your application wants one |
| `JMSRedelivered` | The provider | `true` if the message was delivered before; see the [point-to-point tutorial](../jms-activemq-point-to-point/README.md) |

**Properties** are optional name-value pairs next to the body. The values are primitives or strings. There are three kinds: properties of your application, such as the `instructionType` below; standard properties set by the provider, whose names start with `JMSX` (for example `JMSXDeliveryCount`); and provider-specific ones that start with `JMS_<vendor>`. A consumer can read properties, and select messages on them, without looking at the body.

The **body** comes in five types:

| Message type | Body |
| --- | --- |
| `TextMessage` | A `String`, for example JSON or XML |
| `MapMessage` | Name-value pairs; the values are primitives, strings or byte arrays |
| `ObjectMessage` | A `Serializable` Java object |
| `BytesMessage` | Raw bytes, for example in an existing binary format |
| `StreamMessage` | A sequence of primitive values, written and read in order |

## General Project Overview

Tools used:

* Jakarta Messaging 3.1
* Apache ActiveMQ 6.4
* Jackson 3.3
* SLF4J 2.0
* Logback 1.6
* JUnit 6.1
* AssertJ 3.27
* Java 25
* Maven 3.10 (provided by the Maven wrapper)

Our project has the following directory structure:

```text
jms-activemq-message-types
├── .mvn/wrapper/maven-wrapper.properties
├── mvnw
├── mvnw.cmd
├── pom.xml
└── src
    ├── main
    │   ├── java/com/codenotfound/jms/types
    │   │   ├── Instruction.java
    │   │   ├── InstructionReceiver.java
    │   │   └── InstructionSender.java
    │   └── resources
    │       └── logback.xml
    └── test/java/com/codenotfound/jms/types
        ├── EmbeddedBroker.java
        └── MessageTypesTest.java
```

## Maven Setup

The project has the same dependencies as the [JMS ActiveMQ Example](../jms-activemq-helloworld/README.md#maven-setup), plus [Jackson](https://github.com/FasterXML/jackson) to write and read JSON. Jackson 3 lives in the `tools.jackson` package; Jackson 2 used `com.fasterxml.jackson`.

```xml
    <!-- JSON: turns an object into JSON text and back -->
    <dependency>
      <groupId>tools.jackson.core</groupId>
      <artifactId>jackson-databind</artifactId>
      <version>${jackson.version}</version>
    </dependency>
```

## The Instruction

The object to send is an `Instruction` for a warehouse, with the fields of the `InstructionMessage` in the issue. A record fits well: it is a plain carrier of data. It implements `Serializable`, which only the `ObjectMessage` needs.

```java
package com.codenotfound.jms.types;

import java.io.Serializable;

/**
 * An instruction for a warehouse: what to do with how much of which product.
 */
public record Instruction(int instructionType, int productCode, int quantity, int unitOfMeasure,
    long timestamp) implements Serializable {
}
```

## Send the Instruction

The `InstructionSender` has a method for every format. The `JMSProducer` picks the message type from the type of the body you pass to `send()`: a `Serializable` object becomes an `ObjectMessage`, a `Map` a `MapMessage`, and a `String` a `TextMessage`.

```java
package com.codenotfound.jms.types;

import java.util.Map;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import jakarta.jms.ConnectionFactory;
import jakarta.jms.JMSContext;
import jakarta.jms.JMSProducer;
import jakarta.jms.Queue;
import tools.jackson.databind.json.JsonMapper;

public class InstructionSender implements AutoCloseable {

  private static final Logger LOGGER = LoggerFactory.getLogger(InstructionSender.class);

  private final JsonMapper jsonMapper = JsonMapper.builder().build();
  private final JMSContext context;
  private final Queue queue;

  public InstructionSender(ConnectionFactory connectionFactory, String queueName) {
    context = connectionFactory.createContext();
    queue = context.createQueue(queueName);
  }

  /** Sends the instruction as an ObjectMessage: the record in Java serialization. */
  public void sendAsObject(Instruction instruction) {
    producer(instruction).send(queue, instruction);
    LOGGER.info("sent {} as ObjectMessage", instruction);
  }

  /** Sends the instruction as a MapMessage: one entry per field. */
  public void sendAsMap(Instruction instruction) {
    Map<String, Object> map = Map.of(
        "instructionType", instruction.instructionType(),
        "productCode", instruction.productCode(),
        "quantity", instruction.quantity(),
        "unitOfMeasure", instruction.unitOfMeasure(),
        "timestamp", instruction.timestamp());
    producer(instruction).send(queue, map);
    LOGGER.info("sent {} as MapMessage", instruction);
  }

  /** Sends the instruction as a TextMessage with JSON text. */
  public void sendAsJson(Instruction instruction) {
    String json = jsonMapper.writeValueAsString(instruction);
    producer(instruction).send(queue, json);
    LOGGER.info("sent {} as TextMessage with JSON", json);
  }

  private JMSProducer producer(Instruction instruction) {
    // a property travels next to the body: consumers can read or select on it without the body
    return context.createProducer().setProperty("instructionType", instruction.instructionType());
  }

  @Override
  public void close() {
    context.close();
  }
}
```

Every message also gets the `instructionType` as a property. The `JMSProducer` methods return the producer itself, so you can chain `setProperty()` (and `setPriority()`, `setTimeToLive()` and so on) before the `send()`.

## Receive the Instruction

The `InstructionReceiver` receives a `Message` and turns it into an `Instruction` depending on its type. A `switch` with type patterns (Java 21) handles every message type in one expression:

```java
package com.codenotfound.jms.types;

import java.time.Duration;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import jakarta.jms.ConnectionFactory;
import jakarta.jms.JMSConsumer;
import jakarta.jms.JMSContext;
import jakarta.jms.JMSException;
import jakarta.jms.MapMessage;
import jakarta.jms.Message;
import jakarta.jms.ObjectMessage;
import jakarta.jms.TextMessage;
import tools.jackson.databind.json.JsonMapper;

public class InstructionReceiver implements AutoCloseable {

  private static final Logger LOGGER = LoggerFactory.getLogger(InstructionReceiver.class);

  private final JsonMapper jsonMapper = JsonMapper.builder().build();
  private final JMSContext context;
  private final JMSConsumer consumer;

  public InstructionReceiver(ConnectionFactory connectionFactory, String queueName) {
    this(connectionFactory, queueName, null);
  }

  /**
   * Receives only the messages that match the selector, for example "instructionType = 2".
   */
  public InstructionReceiver(ConnectionFactory connectionFactory, String queueName,
      String messageSelector) {
    context = connectionFactory.createContext();
    consumer = context.createConsumer(context.createQueue(queueName), messageSelector);
  }

  /**
   * Returns the next instruction, or null if none arrived within the timeout.
   */
  public Instruction receive(Duration timeout) throws JMSException {
    Message message = consumer.receive(timeout.toMillis());
    if (message == null) {
      return null;
    }

    Instruction instruction = switch (message) {
      case ObjectMessage objectMessage -> (Instruction) objectMessage.getObject();
      case MapMessage mapMessage -> new Instruction(
          mapMessage.getInt("instructionType"),
          mapMessage.getInt("productCode"),
          mapMessage.getInt("quantity"),
          mapMessage.getInt("unitOfMeasure"),
          mapMessage.getLong("timestamp"));
      case TextMessage textMessage -> jsonMapper.readValue(textMessage.getText(), Instruction.class);
      default -> throw new IllegalArgumentException("unsupported message: " + message);
    };

    LOGGER.info("received {} from a {} with property instructionType={}", instruction,
        message.getClass().getSimpleName(), message.getIntProperty("instructionType"));
    return instruction;
  }

  @Override
  public void close() {
    context.close();
  }
}
```

* An `ObjectMessage` contains the serialized record: `getObject()` deserializes it.
* A `MapMessage` has a typed getter for every value, such as `getInt()` and `getLong()`.
* A `TextMessage` contains the JSON, which the `JsonMapper` reads into the record. Jackson 3 supports records without any annotation.

`getIntProperty()` reads the property that the sender set. The second constructor takes a message selector: more about that below.

> [!NOTE]
> For an `ObjectMessage`, the receiver calls `getObject()` instead of `getBody(Instruction.class)`. When ActiveMQ refuses to deserialize the object (see below), `getBody()` throws a `MessageFormatException` that only says "Message body cannot be read as type", without the reason. `getObject()` throws a `JMSException` with the real cause.

## Which Format to Pick?

| | `ObjectMessage` | `MapMessage` | JSON in a `TextMessage` |
| --- | --- | --- | --- |
| Code to write | None: send the object | A line per field, on both sides | None, with a JSON library |
| Readable by non-Java clients | No | Partly, depends on the protocol | Yes |
| Sender and receiver need the same class | Yes, on both classpaths | No | No |
| Security | Deserialization of untrusted data | Safe | Safe, if you map to known types |

An `ObjectMessage` looks like the easiest way, but it uses Java serialization. The receiver needs the exact class on its classpath, only Java clients can read it, and deserializing data from outside is a known security risk: a crafted message can make the receiver run code. That is why ActiveMQ, since version 5.12.2, only deserializes classes from packages that you trust.

JSON in a `TextMessage` is the usual choice today: any client can read it, the sender and receiver only have to agree on the field names, and you can read the message in the console of the broker. A `MapMessage` is a middle ground without extra library, but you copy every field yourself.

> [!TIP]
> With Spring, a message converter does the JSON part for you. See the [Spring JMS Message Converter Example](https://github.com/code-not-found/spring-jms/blob/master/spring-jms-message-converter/README.md).

## Trust the Packages of an ObjectMessage

By default, ActiveMQ only deserializes the classes of a few packages of its own (`org.apache.activemq`, `org.fusesource.hawtbuf` and `com.thoughtworks.xstream.mapper`) and simple types such as `String` and `Integer`. For any other class, `getObject()` fails. The first test shows it:

```java
  @Test
  void objectMessageOfAnUntrustedClass() throws JMSException {
    String queue = "object.untrusted.q";
    try (InstructionSender sender = new InstructionSender(BROKER.connectionFactory(), queue);
        InstructionReceiver receiver = new InstructionReceiver(BROKER.connectionFactory(), queue)) {
      sender.sendAsObject(RECEIVE);

      assertThatThrownBy(() -> receiver.receive(TIMEOUT))
          .isInstanceOf(JMSException.class)
          .rootCause()
          .isInstanceOf(ClassNotFoundException.class)
          .hasMessageStartingWith("Forbidden class com.codenotfound.jms.types.Instruction!");

      // receive() acknowledged the message before getObject() failed: it is gone
      assertThat(receiver.receive(TIMEOUT)).isNull();
    }
  }
```

```text
jakarta.jms.JMSException: Failed to build body from content. Serializable class not available to broker. Reason: java.lang.ClassNotFoundException: Forbidden class com.codenotfound.jms.types.Instruction! This class is not trusted to be serialized as ObjectMessage payload. Please take a look at http://activemq.apache.org/objectmessage.html for more information on how to configure trusted classes.
```

Note the last assertion: the session acknowledged the message when `receive()` returned it, before `getObject()` failed. So the message is lost. Use `CLIENT_ACKNOWLEDGE` or a transacted session if a message must survive a failure in your code, as the [point-to-point tutorial](../jms-activemq-point-to-point/README.md#the-consumer) explains.

The check happens in the client that deserializes, the receiver, not in the broker. To trust your own classes, list their packages on the `ActiveMQConnectionFactory` of the receiver:

```java
    ActiveMQConnectionFactory trustingFactory = BROKER.connectionFactory();
    trustingFactory.setTrustedPackages(List.of("com.codenotfound.jms.types"));
```

`EmbeddedBroker.connectionFactory()` in this tutorial returns a new `ActiveMQConnectionFactory` for every call, so a test can change its settings. You can also set the trusted packages for the whole JVM, without code, with the system property `-Dorg.apache.activemq.SERIALIZABLE_PACKAGES=com.codenotfound.jms.types` (a comma-separated list). The value `*` and `setTrustAllPackages(true)` trust every class: that switches the protection off. The [ObjectMessage page](https://activemq.apache.org/components/classic/documentation/objectmessage) of the ActiveMQ documentation lists all options.

With the trusting factory, the `ObjectMessage` arrives:

```java
  @Test
  void objectMessageWithTrustedPackage() throws JMSException {
    String queue = "object.q";
    ActiveMQConnectionFactory trustingFactory = BROKER.connectionFactory();
    trustingFactory.setTrustedPackages(List.of("com.codenotfound.jms.types"));

    try (InstructionSender sender = new InstructionSender(BROKER.connectionFactory(), queue);
        InstructionReceiver receiver = new InstructionReceiver(trustingFactory, queue)) {
      sender.sendAsObject(RECEIVE);

      assertThat(receiver.receive(TIMEOUT)).isEqualTo(RECEIVE);
    }
  }
```

## Testing the Other Formats

The `MapMessage` and the JSON tests need no special setup: they send the instruction and check that the receiver returns an equal record. Records get an `equals()` method that compares all fields, so `isEqualTo()` checks every field at once.

```java
  @Test
  void mapMessage() throws JMSException {
    String queue = "map.q";
    try (InstructionSender sender = new InstructionSender(BROKER.connectionFactory(), queue);
        InstructionReceiver receiver = new InstructionReceiver(BROKER.connectionFactory(), queue)) {
      sender.sendAsMap(RECEIVE);

      assertThat(receiver.receive(TIMEOUT)).isEqualTo(RECEIVE);
    }
  }

  @Test
  void json() throws JMSException {
    String queue = "json.q";
    try (InstructionSender sender = new InstructionSender(BROKER.connectionFactory(), queue);
        InstructionReceiver receiver = new InstructionReceiver(BROKER.connectionFactory(), queue)) {
      sender.sendAsJson(RECEIVE);

      assertThat(receiver.receive(TIMEOUT)).isEqualTo(RECEIVE);
    }
  }
```

A message type that the receiver doesn't know ends in the `default` branch of the `switch`. The test sends a `byte[]`, which the `JMSProducer` turns into a `BytesMessage`:

```java
  @Test
  void unsupportedMessageType() {
    String queue = "bytes.q";
    try (JMSContext context = BROKER.connectionFactory().createContext();
        InstructionReceiver receiver = new InstructionReceiver(BROKER.connectionFactory(), queue)) {
      // a byte[] body becomes a BytesMessage
      context.createProducer().send(context.createQueue(queue), new byte[] {4, 7, 1, 1});

      assertThatThrownBy(() -> receiver.receive(TIMEOUT))
          .isInstanceOf(IllegalArgumentException.class)
          .hasMessageStartingWith("unsupported message: ActiveMQBytesMessage");
    }
  }
```

## Select on a Property

A message selector is a condition on the headers and properties of a message, in a subset of SQL: `instructionType = 2`, `JMSPriority > 4 AND region IN ('EU', 'US')`. A consumer with a selector only receives the messages that match it. The selector can't look at the body, which is why the sender copies the instruction type into a property.

The test sends a receive (type 1) and a ship (type 2) instruction. A receiver for shipping instructions only gets the second one. The first one stays on the queue for another consumer:

```java
  @Test
  void selectOnAProperty() throws JMSException {
    String queue = "selector.q";
    try (InstructionSender sender = new InstructionSender(BROKER.connectionFactory(), queue)) {
      sender.sendAsJson(RECEIVE);
      sender.sendAsJson(SHIP);
    }

    // only interested in shipping instructions
    try (InstructionReceiver shipping =
        new InstructionReceiver(BROKER.connectionFactory(), queue, "instructionType = 2")) {
      assertThat(shipping.receive(TIMEOUT)).isEqualTo(SHIP);
      assertThat(shipping.receive(TIMEOUT)).isNull();
    }

    // the other message is still on the queue, for another consumer
    try (InstructionReceiver all = new InstructionReceiver(BROKER.connectionFactory(), queue)) {
      assertThat(all.receive(TIMEOUT)).isEqualTo(RECEIVE);
    }
  }
```

The [Message Javadoc](https://jakarta.ee/specifications/messaging/3.1/apidocs/jakarta.messaging/jakarta/jms/Message.html) describes the full selector syntax.

Run the tests with the Maven wrapper:

```shell
./mvnw test
```

```text
[INFO] -------------------------------------------------------
[INFO]  T E S T S
[INFO] -------------------------------------------------------
[INFO] Running com.codenotfound.jms.types.MessageTypesTest
20:19:17.367 INFO  [main] c.c.jms.types.InstructionSender - sent Instruction[instructionType=1, productCode=4711, quantity=120, unitOfMeasure=3, timestamp=1766000000000] as ObjectMessage
20:19:17.389 INFO  [main] c.c.jms.types.InstructionReceiver - received Instruction[instructionType=1, productCode=4711, quantity=120, unitOfMeasure=3, timestamp=1766000000000] from a ActiveMQObjectMessage with property instructionType=1
20:19:17.435 INFO  [main] c.c.jms.types.InstructionSender - sent {"instructionType":1,"productCode":4711,"quantity":120,"unitOfMeasure":3,"timestamp":1766000000000} as TextMessage with JSON
20:19:17.466 INFO  [main] c.c.jms.types.InstructionReceiver - received Instruction[instructionType=1, productCode=4711, quantity=120, unitOfMeasure=3, timestamp=1766000000000] from a ActiveMQTextMessage with property instructionType=1
20:19:17.478 INFO  [main] c.c.jms.types.InstructionSender - sent Instruction[instructionType=1, productCode=4711, quantity=120, unitOfMeasure=3, timestamp=1766000000000] as MapMessage
20:19:17.479 INFO  [main] c.c.jms.types.InstructionReceiver - received Instruction[instructionType=1, productCode=4711, quantity=120, unitOfMeasure=3, timestamp=1766000000000] from a ActiveMQMapMessage with property instructionType=1
20:19:17.492 INFO  [main] c.c.jms.types.InstructionSender - sent {"instructionType":1,"productCode":4711,"quantity":120,"unitOfMeasure":3,"timestamp":1766000000000} as TextMessage with JSON
20:19:17.494 INFO  [main] c.c.jms.types.InstructionSender - sent {"instructionType":2,"productCode":4711,"quantity":20,"unitOfMeasure":3,"timestamp":1766000060000} as TextMessage with JSON
20:19:17.504 INFO  [main] c.c.jms.types.InstructionReceiver - received Instruction[instructionType=2, productCode=4711, quantity=20, unitOfMeasure=3, timestamp=1766000060000] from a ActiveMQTextMessage with property instructionType=2
20:19:18.511 INFO  [main] c.c.jms.types.InstructionReceiver - received Instruction[instructionType=1, productCode=4711, quantity=120, unitOfMeasure=3, timestamp=1766000000000] from a ActiveMQTextMessage with property instructionType=1
20:19:18.519 INFO  [main] c.c.jms.types.InstructionSender - sent Instruction[instructionType=1, productCode=4711, quantity=120, unitOfMeasure=3, timestamp=1766000000000] as ObjectMessage
[INFO] Tests run: 6, Failures: 0, Errors: 0, Skipped: 0, Time elapsed: 2.782 s -- in com.codenotfound.jms.types.MessageTypesTest
[INFO]
[INFO] Results:
[INFO]
[INFO] Tests run: 6, Failures: 0, Errors: 0, Skipped: 0
[INFO]
[INFO] ------------------------------------------------------------------------
[INFO] BUILD SUCCESS
```

The last line is the untrusted `ObjectMessage`: it is sent, but never logged as received, because `getObject()` fails.

In this tutorial you learned the parts of a JMS message, how to send an object as an `ObjectMessage`, a `MapMessage` or JSON, why ActiveMQ only deserializes trusted classes, and how a consumer selects messages on a property.

Next, find out how to give important messages a head start in the [JMS Message Priority Example](../jms-activemq-priority/README.md).

If you found this sample useful or have a question you would like to ask, [open an issue or start a discussion on GitHub](https://github.com/code-not-found/jms/issues).
