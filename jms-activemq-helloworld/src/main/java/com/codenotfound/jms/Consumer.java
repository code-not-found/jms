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
