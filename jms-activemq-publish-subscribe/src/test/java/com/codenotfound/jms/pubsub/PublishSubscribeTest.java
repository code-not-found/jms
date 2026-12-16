package com.codenotfound.jms.pubsub;

import static org.assertj.core.api.Assertions.assertThat;

import java.time.Duration;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;

class PublishSubscribeTest {

  private static final Duration TIMEOUT = Duration.ofSeconds(1);

  @RegisterExtension
  private static final EmbeddedBroker BROKER = new EmbeddedBroker();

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
}
