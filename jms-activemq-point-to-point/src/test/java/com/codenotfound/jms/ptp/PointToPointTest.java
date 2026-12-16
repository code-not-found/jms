package com.codenotfound.jms.ptp;

import static org.assertj.core.api.Assertions.assertThat;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;

import jakarta.jms.JMSException;

class PointToPointTest {

  private static final Duration TIMEOUT = Duration.ofSeconds(1);

  @RegisterExtension
  private static final EmbeddedBroker BROKER = new EmbeddedBroker();

  @Test
  void getGreeting() throws JMSException {
    try (Producer producer = new Producer(BROKER.connectionFactory(), "pointtopoint.q");
        Consumer consumer = new Consumer("consumer", BROKER.connectionFactory(), "pointtopoint.q")) {
      producer.sendName("Frodo", "Baggins");

      assertThat(consumer.getGreeting(TIMEOUT, true)).isEqualTo("Hello Frodo Baggins!");
    }
  }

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

  private static List<String> receiveAll(Consumer consumer) throws JMSException {
    List<String> greetings = new ArrayList<>();
    String greeting;
    while (!(greeting = consumer.getGreeting(TIMEOUT, true)).equals(Consumer.NO_GREETING)) {
      greetings.add(greeting);
    }
    return greetings;
  }
}
