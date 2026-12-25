# JMS ActiveMQ Example

_This tutorial is also on [codenotfound.com](https://codenotfound.com/blog/jms-activemq-helloworld/)._

This guide walks you through sending a message to a queue and receiving it again with the plain [Jakarta Messaging](https://jakarta.ee/specifications/messaging/) API (JMS) and [Apache ActiveMQ](https://activemq.apache.org/components/classic/) as the message broker. You will use the simplified API of JMS 2.0 and, for comparison, the classic API that you still find in a lot of code.

## What You Will Build

You will build a producer that sends a first and last name to a queue, and a consumer that turns the name it receives into a greeting. Tests start an embedded ActiveMQ broker and check the greeting, also when there is no message.

## What You Need

* About 12 minutes to read
* A favorite text editor or IDE
* A JDK, version 17 or later. The example uses Java 25.
* Nothing else: the Maven wrapper downloads Maven for you, and the tests start their own embedded broker.

> [!TIP]
> If you want to learn more about JMS, head over to the [JMS tutorials page](../README.md).

## The JMS Programming Model

To send and receive messages you need a JMS provider, a message broker that keeps the messages until someone receives them. This tutorial uses Apache ActiveMQ ("ActiveMQ Classic"). Other providers are [Apache Artemis](https://artemis.apache.org/) and IBM MQ, for example. Your code only talks to the `jakarta.jms` interfaces, so it works with any of them.

These are the building blocks of the API:

```mermaid
flowchart TD
    CF[ConnectionFactory] -->|createContext| CTX[JMSContext]
    CF -->|createConnection| C[Connection]
    C -->|createSession| S[Session]
    CTX -->|createProducer| JP[JMSProducer]
    CTX -->|createConsumer| JC[JMSConsumer]
    S -->|createProducer| MP[MessageProducer]
    S -->|createConsumer| MC[MessageConsumer]
    JP -->|sends to| D[(Destination: queue or topic)]
    MP -->|sends to| D
    D -->|delivers to| JC
    D -->|delivers to| MC
```

* A `ConnectionFactory` holds the settings to connect to the broker, such as its URL. It is the only object whose class comes from the provider: here an `ActiveMQConnectionFactory`. In an application server you look it up instead (JNDI or `@Resource`), because an administrator configures it.
* A `Connection` is the (TCP) connection to the broker. Close it when you are done: that also closes everything created from it.
* A `Session` is a single-threaded context to send and receive messages. It also groups sends and receives into a transaction if you ask for one.
* A `MessageProducer` sends messages to a destination, and a `MessageConsumer` receives them.
* A `Destination` is where a message goes: a queue (point-to-point) or a topic (publish/subscribe).

JMS 2.0 added the simplified API: a [`JMSContext`](https://jakarta.ee/specifications/messaging/3.1/apidocs/jakarta.messaging/jakarta/jms/JMSContext.html) combines a `Connection` and a `Session` in one object. It throws unchecked exceptions (`JMSRuntimeException`) instead of the checked `JMSException`, can send a `String` or an object directly without creating a message first, and starts the connection by itself when you create a consumer. Like a session, a `JMSContext` must only be used by one thread at a time.

The JMS 2.0 API (2013) is part of Java EE 7. When Java EE moved to the Eclipse Foundation, it became Jakarta Messaging and since version 3.0 the package is `jakarta.jms` instead of `javax.jms`. The API itself didn't change, so the JMS 2.0 documentation is still valid.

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
jms-activemq-helloworld
├── .mvn/wrapper/maven-wrapper.properties
├── mvnw
├── mvnw.cmd
├── pom.xml
└── src
    ├── main
    │   ├── java/com/codenotfound/jms
    │   │   ├── ClassicConsumer.java
    │   │   ├── ClassicProducer.java
    │   │   ├── Consumer.java
    │   │   └── Producer.java
    │   └── resources
    │       └── logback.xml
    └── test/java/com/codenotfound/jms
        ├── ClassicHelloWorldTest.java
        ├── EmbeddedBroker.java
        └── HelloWorldTest.java
```

## Maven Setup

The project has these dependencies:

* `jakarta.jms-api` is the API: the `jakarta.jms` interfaces that our code uses.
* `activemq-broker` is the ActiveMQ broker. It also brings `activemq-client`, the client library that contains the `ActiveMQConnectionFactory`. Only the tests use them: they start an embedded broker and create the connection factory. In an application that connects to a running broker, you only need `activemq-client`.
* `slf4j-api` is the [SLF4J](https://www.slf4j.org/manual.html) logging API that our code logs with, and `logback-classic` is [Logback](https://logback.qos.ch/manual/introduction.html), the implementation that writes the log lines. ActiveMQ logs through SLF4J too.

The tests use [JUnit](https://docs.junit.org/current/) and [AssertJ](https://docs.assertj.dev/assertj-core/3.27/). The versions are properties, so you can see and change them in one place.

```xml
<?xml version="1.0" encoding="UTF-8"?>
<project xmlns="http://maven.apache.org/POM/4.0.0" xmlns:xsi="http://www.w3.org/2001/XMLSchema-instance"
  xsi:schemaLocation="http://maven.apache.org/POM/4.0.0 https://maven.apache.org/xsd/maven-4.0.0.xsd">
  <modelVersion>4.0.0</modelVersion>

  <groupId>com.codenotfound</groupId>
  <artifactId>jms-activemq-helloworld</artifactId>
  <version>0.0.1-SNAPSHOT</version>

  <name>jms-activemq-helloworld</name>
  <description>JMS ActiveMQ Example</description>
  <url>https://github.com/code-not-found/jms/tree/master/jms-activemq-helloworld</url>

  <properties>
    <java.version>25</java.version>
    <maven.compiler.release>${java.version}</maven.compiler.release>
    <project.build.sourceEncoding>UTF-8</project.build.sourceEncoding>

    <jakarta.jms-api.version>3.1.0</jakarta.jms-api.version>
    <activemq.version>6.4.0</activemq.version>
    <slf4j.version>2.0.20</slf4j.version>
    <logback.version>1.6.10</logback.version>
    <junit.version>6.1.3</junit.version>
    <assertj.version>3.27.7</assertj.version>

    <maven-compiler-plugin.version>3.16.0</maven-compiler-plugin.version>
    <maven-surefire-plugin.version>3.7.0</maven-surefire-plugin.version>
  </properties>

  <dependencyManagement>
    <dependencies>
      <dependency>
        <groupId>org.junit</groupId>
        <artifactId>junit-bom</artifactId>
        <version>${junit.version}</version>
        <type>pom</type>
        <scope>import</scope>
      </dependency>
    </dependencies>
  </dependencyManagement>

  <dependencies>
    <!-- the API: the jakarta.jms interfaces the code uses -->
    <dependency>
      <groupId>jakarta.jms</groupId>
      <artifactId>jakarta.jms-api</artifactId>
      <version>${jakarta.jms-api.version}</version>
    </dependency>
    <!-- logging: the SLF4J API in the code, Logback as the implementation -->
    <dependency>
      <groupId>org.slf4j</groupId>
      <artifactId>slf4j-api</artifactId>
      <version>${slf4j.version}</version>
    </dependency>
    <dependency>
      <groupId>ch.qos.logback</groupId>
      <artifactId>logback-classic</artifactId>
      <version>${logback.version}</version>
      <scope>runtime</scope>
    </dependency>

    <!-- the provider: an embedded ActiveMQ broker and its client, only for the tests -->
    <dependency>
      <groupId>org.apache.activemq</groupId>
      <artifactId>activemq-broker</artifactId>
      <version>${activemq.version}</version>
      <scope>test</scope>
    </dependency>
    <dependency>
      <groupId>org.junit.jupiter</groupId>
      <artifactId>junit-jupiter</artifactId>
      <scope>test</scope>
    </dependency>
    <dependency>
      <groupId>org.assertj</groupId>
      <artifactId>assertj-core</artifactId>
      <version>${assertj.version}</version>
      <scope>test</scope>
    </dependency>
  </dependencies>

  <build>
    <plugins>
      <plugin>
        <groupId>org.apache.maven.plugins</groupId>
        <artifactId>maven-compiler-plugin</artifactId>
        <version>${maven-compiler-plugin.version}</version>
      </plugin>
      <plugin>
        <groupId>org.apache.maven.plugins</groupId>
        <artifactId>maven-surefire-plugin</artifactId>
        <version>${maven-surefire-plugin.version}</version>
      </plugin>
    </plugins>
  </build>

</project>
```

> [!NOTE]
> Older code uses `javax.jms` and the `activemq-all` JAR. ActiveMQ 6 implements Jakarta Messaging 3.1, so when you upgrade, you change the imports to `jakarta.jms`. `activemq-all` still exists, but it is a shaded JAR with copies of other libraries, SLF4J among them: pick the modules you need instead.

## Send a Message

The `Producer` gets a `ConnectionFactory` and the name of a queue. It creates a `JMSContext` and from it the `Queue` object. `createQueue()` doesn't create anything on the broker: it only gives you an object that refers to the queue by its name. ActiveMQ creates the queue on the fly the first time a producer or consumer uses it.

`sendName()` joins the first and last name. `createProducer()` returns a `JMSProducer`, a lightweight object that you create for every send, and its `send()` method wraps the `String` in a `TextMessage` and sends it to the queue.

```java
package com.codenotfound.jms;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import jakarta.jms.ConnectionFactory;
import jakarta.jms.JMSContext;
import jakarta.jms.Queue;

public class Producer implements AutoCloseable {

  private static final Logger LOGGER = LoggerFactory.getLogger(Producer.class);

  private final JMSContext context;
  private final Queue queue;

  public Producer(ConnectionFactory connectionFactory, String queueName) {
    // one JMSContext = one connection and one session
    context = connectionFactory.createContext();
    queue = context.createQueue(queueName);
  }

  public void sendName(String firstName, String lastName) {
    String text = firstName + " " + lastName;

    // sends the String as the body of a TextMessage
    context.createProducer().send(queue, text);

    LOGGER.info("sent message with text='{}'", text);
  }

  @Override
  public void close() {
    context.close();
  }
}
```

The `Producer` implements `AutoCloseable`: `close()` closes the context and with it the connection to the broker. If you don't close it, the connection stays open until the broker notices that the client is gone.

## Receive a Message

The `Consumer` creates a `JMSConsumer` for the queue. Creating a consumer also starts the connection, so messages start to flow from the broker to the consumer.

`getGreeting()` calls `receiveBody()`, which waits for the next message and returns its body as a `String`. The timeout makes sure the call doesn't wait forever: when no message arrives within it, `receiveBody()` returns `null` and the consumer returns `no greeting`. Don't pass a timeout of 0: that means "no timeout", and the call waits until a message arrives.

```java
package com.codenotfound.jms;

import java.time.Duration;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import jakarta.jms.ConnectionFactory;
import jakarta.jms.JMSConsumer;
import jakarta.jms.JMSContext;

public class Consumer implements AutoCloseable {

  private static final Logger LOGGER = LoggerFactory.getLogger(Consumer.class);

  static final String NO_GREETING = "no greeting";

  private final JMSContext context;
  private final JMSConsumer consumer;

  public Consumer(ConnectionFactory connectionFactory, String queueName) {
    context = connectionFactory.createContext();
    // creating a consumer also starts the connection, so messages start to arrive
    consumer = context.createConsumer(context.createQueue(queueName));
  }

  public String getGreeting(Duration timeout) {
    // waits at most the timeout for a message, and returns null if none arrived
    String text = consumer.receiveBody(String.class, timeout.toMillis());

    String greeting = text == null ? NO_GREETING : "Hello " + text + "!";
    // the text comes from outside: replace line breaks, so it can't forge log lines
    LOGGER.info("greeting='{}'", greeting.replaceAll("[\r\n]", "_"));
    return greeting;
  }

  @Override
  public void close() {
    context.close();
  }
}
```

The text in a message comes from outside your application, from whoever sent it. Before the consumer logs it, it replaces line breaks: otherwise a sender could add fake lines to your log ([log injection](https://owasp.org/www-community/attacks/Log_Injection)).

The session acknowledges the message automatically when `receiveBody()` returns it (`AUTO_ACKNOWLEDGE`, the default), so the broker removes it from the queue. The [point-to-point tutorial](../jms-activemq-point-to-point/README.md) shows what happens when a consumer doesn't acknowledge a message.

## The Classic API

Before JMS 2.0 you needed a `Connection`, a `Session` and a `MessageProducer`, and you created the `TextMessage` yourself. This is the same producer with the classic API, which still works and which you find in a lot of existing code:

```java
  public ClassicProducer(ConnectionFactory connectionFactory, String queueName)
      throws JMSException {
    connection = connectionFactory.createConnection();
    session = connection.createSession(false, Session.AUTO_ACKNOWLEDGE);
    Queue queue = session.createQueue(queueName);
    messageProducer = session.createProducer(queue);
  }

  public void sendName(String firstName, String lastName) throws JMSException {
    String text = firstName + " " + lastName;

    TextMessage textMessage = session.createTextMessage(text);
    messageProducer.send(textMessage);

    LOGGER.info("sent message with text='{}'", text);
  }

  @Override
  public void close() throws JMSException {
    // also closes the session and the producer
    connection.close();
  }
```

`createSession(false, Session.AUTO_ACKNOWLEDGE)` asks for a session without a transaction that acknowledges every received message automatically. The `MessageProducer` is bound to the queue. If you pass `null` instead of a queue, you get an "unidentified" producer that takes the destination on every `send()`. A `JMSProducer` of the simplified API is always like that.

The classic consumer has one trap: its connection doesn't start by itself. Without `connection.start()` the consumer receives nothing, and the messages stay on the queue.

```java
  public ClassicConsumer(ConnectionFactory connectionFactory, String queueName)
      throws JMSException {
    connection = connectionFactory.createConnection();
    session = connection.createSession(false, Session.AUTO_ACKNOWLEDGE);
    Queue queue = session.createQueue(queueName);
    messageConsumer = session.createConsumer(queue);

    // without start() the consumer never receives a message
    connection.start();
  }

  public String getGreeting(Duration timeout) throws JMSException {
    Message message = messageConsumer.receive(timeout.toMillis());

    String greeting = Consumer.NO_GREETING;
    if (message instanceof TextMessage textMessage) {
      greeting = "Hello " + textMessage.getText() + "!";
    }
    // the text comes from outside: replace line breaks, so it can't forge log lines
    LOGGER.info("greeting='{}'", greeting.replaceAll("[\r\n]", "_"));
    return greeting;
  }
```

`receive()` returns a `Message` (or `null`), so you check its type and get the text from the `TextMessage` yourself. Every method throws the checked `JMSException`.

## Logging

The `logback.xml` in `src/main/resources` configures Logback: it writes log lines to the console, shows only warnings and errors of libraries such as ActiveMQ, and the `INFO` lines of our own `com.codenotfound` code.

```xml
<?xml version="1.0" encoding="UTF-8"?>
<configuration>

  <appender name="CONSOLE" class="ch.qos.logback.core.ConsoleAppender">
    <encoder>
      <pattern>%d{HH:mm:ss.SSS} %-5level [%thread] %logger{36} - %msg%n</pattern>
    </encoder>
  </appender>

  <logger name="com.codenotfound" level="INFO" />

  <root level="WARN">
    <appender-ref ref="CONSOLE" />
  </root>

</configuration>
```

## An Embedded Broker for the Tests

The tests need a broker. Instead of asking you to install and start one, a small [JUnit extension](https://docs.junit.org/current/extensions/overview.html) starts an ActiveMQ `BrokerService` inside the test JVM before the tests of a class and stops it afterwards:

```java
  @Override
  public void beforeAll(ExtensionContext extensionContext) throws Exception {
    broker = new BrokerService();
    // keep the messages in memory and don't register MBeans
    broker.setPersistent(false);
    broker.setUseJmx(false);
    // port 0: listen on a free port, so the test never clashes with a running broker
    TransportConnector connector = broker.addConnector("tcp://localhost:0");
    broker.start();
    broker.waitUntilStarted();

    connectionFactory = new ActiveMQConnectionFactory(connector.getPublishableConnectString());
  }

  @Override
  public void afterAll(ExtensionContext extensionContext) throws Exception {
    broker.stop();
    broker.waitUntilStopped();
  }
```

The broker listens on a TCP port, so the clients connect over the network exactly as they would to a real broker. `getPublishableConnectString()` returns the URL with the port the broker picked, such as `tcp://localhost:53187`, and the extension creates an `ActiveMQConnectionFactory` for it. That is the only place where the code depends on ActiveMQ. The ActiveMQ documentation explains [other ways to embed a broker](https://activemq.apache.org/components/classic/documentation/how-do-i-embed-a-broker-inside-a-connection).

To use a real broker instead, create the factory with its URL, for example `new ActiveMQConnectionFactory("tcp://localhost:61616")`. [Run ActiveMQ Locally](https://github.com/code-not-found/spring-jms/blob/master/docs/run-activemq-locally.md) in the Spring JMS tutorials shows how to start one with Docker.

## Testing the Producer and Consumer

`HelloWorldTest` registers the extension in a static field, so there is one broker for all tests of the class. Before every test it creates a producer and a consumer for the `helloworld.q` queue, and closes them afterwards.

The first test sends a name and checks the greeting. The second one checks that the consumer returns `no greeting` when the queue is empty.

```java
  @RegisterExtension
  private static final EmbeddedBroker BROKER = new EmbeddedBroker();

  private Producer producer;
  private Consumer consumer;

  @BeforeEach
  void setUp() {
    producer = new Producer(BROKER.connectionFactory(), QUEUE);
    consumer = new Consumer(BROKER.connectionFactory(), QUEUE);
  }

  @AfterEach
  void tearDown() {
    producer.close();
    consumer.close();
  }

  @Test
  void getGreeting() {
    producer.sendName("John", "Doe");

    assertThat(consumer.getGreeting(TIMEOUT)).isEqualTo("Hello John Doe!");
  }

  @Test
  void noGreeting() {
    assertThat(consumer.getGreeting(TIMEOUT)).isEqualTo("no greeting");
  }
```

`ClassicHelloWorldTest` does the same with the classic classes, in a `try`-with-resources block. One more test sends with the classic producer and receives with the simplified consumer: both use the same broker and the same messages, so you can mix them.

```java
  @Test
  void bothApisShareTheBroker() throws JMSException {
    // a message is a message: the API used to send it doesn't matter to the receiver
    try (ClassicProducer producer = new ClassicProducer(BROKER.connectionFactory(), QUEUE);
        Consumer consumer = new Consumer(BROKER.connectionFactory(), QUEUE)) {
      producer.sendName("Max", "Mustermann");

      assertThat(consumer.getGreeting(TIMEOUT)).isEqualTo("Hello Max Mustermann!");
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
[INFO] Running com.codenotfound.jms.ClassicHelloWorldTest
20:08:54.992 INFO  [main] c.codenotfound.jms.ClassicProducer - sent message with text='Jane Doe'
20:08:55.003 INFO  [main] c.codenotfound.jms.ClassicConsumer - greeting='Hello Jane Doe!'
20:08:56.051 INFO  [main] c.codenotfound.jms.ClassicConsumer - greeting='no greeting'
20:08:56.064 INFO  [main] c.codenotfound.jms.ClassicProducer - sent message with text='Max Mustermann'
20:08:56.066 INFO  [main] com.codenotfound.jms.Consumer - greeting='Hello Max Mustermann!'
[INFO] Tests run: 3, Failures: 0, Errors: 0, Skipped: 0, Time elapsed: 1.538 s -- in com.codenotfound.jms.ClassicHelloWorldTest
[INFO] Running com.codenotfound.jms.HelloWorldTest
20:08:56.097 INFO  [main] com.codenotfound.jms.Producer - sent message with text='John Doe'
20:08:56.098 INFO  [main] com.codenotfound.jms.Consumer - greeting='Hello John Doe!'
20:08:57.109 INFO  [main] com.codenotfound.jms.Consumer - greeting='no greeting'
[INFO] Tests run: 2, Failures: 0, Errors: 0, Skipped: 0, Time elapsed: 1.031 s -- in com.codenotfound.jms.HelloWorldTest
[INFO]
[INFO] Results:
[INFO]
[INFO] Tests run: 5, Failures: 0, Errors: 0, Skipped: 0
[INFO]
[INFO] ------------------------------------------------------------------------
[INFO] BUILD SUCCESS
```

The message arrives within milliseconds. The `no greeting` tests take a second each: that is the timeout the consumer waits for a message that never comes.

In this tutorial you learned the building blocks of the JMS API, how to send and receive a message with a `JMSContext` and with the classic API, and how to test it all against an embedded ActiveMQ broker.

Next, find out what makes a queue a queue in the [JMS Point-to-Point Example](../jms-activemq-point-to-point/README.md).

If you found this sample useful or have a question you would like to ask, [open an issue or start a discussion on GitHub](https://github.com/code-not-found/jms/issues).
