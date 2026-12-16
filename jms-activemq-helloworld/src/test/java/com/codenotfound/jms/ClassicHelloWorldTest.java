package com.codenotfound.jms;

import static org.assertj.core.api.Assertions.assertThat;

import java.time.Duration;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;

import jakarta.jms.JMSException;

class ClassicHelloWorldTest {

  private static final String QUEUE = "helloworld.q";
  private static final Duration TIMEOUT = Duration.ofSeconds(1);

  @RegisterExtension
  private static final EmbeddedBroker BROKER = new EmbeddedBroker();

  @Test
  void getGreeting() throws JMSException {
    try (ClassicProducer producer = new ClassicProducer(BROKER.connectionFactory(), QUEUE);
        ClassicConsumer consumer = new ClassicConsumer(BROKER.connectionFactory(), QUEUE)) {
      producer.sendName("Jane", "Doe");

      assertThat(consumer.getGreeting(TIMEOUT)).isEqualTo("Hello Jane Doe!");
    }
  }

  @Test
  void noGreeting() throws JMSException {
    try (ClassicConsumer consumer = new ClassicConsumer(BROKER.connectionFactory(), QUEUE)) {
      assertThat(consumer.getGreeting(TIMEOUT)).isEqualTo("no greeting");
    }
  }

  @Test
  void bothApisShareTheBroker() throws JMSException {
    // a message is a message: the API used to send it doesn't matter to the receiver
    try (ClassicProducer producer = new ClassicProducer(BROKER.connectionFactory(), QUEUE);
        Consumer consumer = new Consumer(BROKER.connectionFactory(), QUEUE)) {
      producer.sendName("Max", "Mustermann");

      assertThat(consumer.getGreeting(TIMEOUT)).isEqualTo("Hello Max Mustermann!");
    }
  }
}
