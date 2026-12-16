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
