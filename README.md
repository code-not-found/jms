# JMS Tutorials

[![Build](https://github.com/code-not-found/jms/actions/workflows/build.yml/badge.svg)](https://github.com/code-not-found/jms/actions/workflows/build.yml)
[![CodeQL](https://github.com/code-not-found/jms/actions/workflows/codeql.yml/badge.svg)](https://github.com/code-not-found/jms/actions/workflows/codeql.yml)
[![Quality Gate Status](https://sonarcloud.io/api/project_badges/measure?project=code-not-found_jms&metric=alert_status)](https://sonarcloud.io/summary/new_code?id=code-not-found_jms)
[![Coverage](https://sonarcloud.io/api/project_badges/measure?project=code-not-found_jms&metric=coverage)](https://sonarcloud.io/summary/new_code?id=code-not-found_jms)
[![MIT licensed](https://img.shields.io/badge/license-MIT-blue.svg)](./LICENSE)

_These tutorials are also on [codenotfound.com](https://codenotfound.com/topics/jms/)._

Hands-on tutorials that show how to send and receive messages with the plain [Jakarta Messaging](https://jakarta.ee/specifications/messaging/) API (JMS) and [Apache ActiveMQ](https://activemq.apache.org/components/classic/).

Every tutorial is a **self-contained Maven project** with detailed explanations, working source code and tests that prove it works. The explanation lives in the `README.md` of each folder, right next to the code it describes. Everything is built and tested on every change with **Jakarta Messaging 3.1**, **ActiveMQ 6.4** and **Java 25**. The examples are plain Java: no framework needed.

## What is JMS?

The Java Message Service (JMS) is the standard Java API to send messages to and receive messages from a message broker. The sender and the receiver don't talk to each other directly: the broker keeps the message until the receiver takes it, so they don't have to run at the same time, or even know about each other.

JMS used to be part of Java EE in the `javax.jms` package. Since Jakarta Messaging 3.0 it lives in the `jakarta.jms` package. JMS 2.0 added a simplified API around a `JMSContext`, which these tutorials use. The original API, with a separate `Connection`, `Session` and `MessageProducer`, still works and is shown once in the first tutorial, so you recognize it in older code.

> [!TIP]
> Do you use Spring? Spring JMS takes care of the connections, sessions and listener threads for you. See the [Spring JMS tutorials](https://github.com/code-not-found/spring-jms).

## Tutorials

The tutorials are ordered as a learning path. If you are new to JMS, start at the top.

_Would you like to see another tutorial? [Open an issue](https://github.com/code-not-found/jms/issues)._

### Basics

| Tutorial | What you will learn |
| --- | --- |
| [JMS ActiveMQ Example](jms-activemq-helloworld/README.md) | Send and receive a text message with a `JMSContext`, and the same with the classic `Connection` and `Session` API |

### Messaging models

| Tutorial | What you will learn |
| --- | --- |
| [JMS Point-to-Point Example](jms-activemq-point-to-point/README.md) | Queues: every message goes to one consumer, waits until someone takes it, and comes back when it isn't acknowledged |
| [JMS Publish/Subscribe Example](jms-activemq-publish-subscribe/README.md) | Topics: every subscriber gets a copy, and a durable subscription keeps the messages for a subscriber that is away |

### Messages

| Tutorial | What you will learn |
| --- | --- |
| [JMS Message Types Example](jms-activemq-message-types/README.md) | Send a Java object as an `ObjectMessage`, a `MapMessage` or JSON in a `TextMessage`, why ActiveMQ only trusts some classes, and message properties |
| [JMS Message Priority Example](jms-activemq-priority/README.md) | Give important messages a higher priority, and what the broker and the consumer need for the order to work |

## Requirements

* A JDK. The tutorials use **Java 25**, a free open source build is available from [Eclipse Temurin](https://adoptium.net/temurin/releases/?version=25). ActiveMQ 6 runs on Java 17 and higher, so an older JDK works if you change the `java.version` property in the `pom.xml`. The [message types tutorial](jms-activemq-message-types/README.md) needs Java 21, for its `switch` with type patterns.
* Nothing else: every project contains the [Maven wrapper](https://maven.apache.org/tools/wrapper/), so you build it with `./mvnw verify` (`mvnw verify` on Windows). Run `./mvnw verify` in the repository root to build all tutorials at once.
* The tests start an embedded ActiveMQ broker, so you don't need to install a broker or Docker to run them.

## Looking for the old versions?

These tutorials used to target Java 8, the `javax.jms` API and ActiveMQ 5.15, and needed a running broker to pass the tests. That code is still available under the [`legacy` tag](https://github.com/code-not-found/jms/tree/legacy).

## References

* [Jakarta Messaging 3.1 specification](https://jakarta.ee/specifications/messaging/3.1/)
* [Jakarta Messaging API documentation (Javadoc)](https://jakarta.ee/specifications/messaging/3.1/apidocs/jakarta.messaging/module-summary.html)
* [Apache ActiveMQ Classic - Documentation](https://activemq.apache.org/components/classic/documentation/)
* [GitHub - apache/activemq](https://github.com/apache/activemq)
* [Stack Overflow - JMS Questions](https://stackoverflow.com/questions/tagged/jms)
