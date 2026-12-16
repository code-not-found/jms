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
