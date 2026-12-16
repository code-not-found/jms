package com.codenotfound.jms.priority;

import static org.assertj.core.api.Assertions.assertThat;

import java.time.Duration;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;

import jakarta.jms.ConnectionFactory;
import jakarta.jms.JMSException;

class PriorityTest {

  private static final Duration TIMEOUT = Duration.ofMillis(500);

  /** A broker whose queues deliver messages by priority. */
  @RegisterExtension
  private static final EmbeddedBroker PRIORITY_BROKER = new EmbeddedBroker(true);

  /** A broker with the default settings: first in, first out. */
  @RegisterExtension
  private static final EmbeddedBroker DEFAULT_BROKER = new EmbeddedBroker(false);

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
}
