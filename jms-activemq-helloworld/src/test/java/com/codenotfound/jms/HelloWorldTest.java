package com.codenotfound.jms;

import static org.assertj.core.api.Assertions.assertThat;

import java.time.Duration;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;

class HelloWorldTest {

  private static final String QUEUE = "helloworld.q";
  private static final Duration TIMEOUT = Duration.ofSeconds(1);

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
}
