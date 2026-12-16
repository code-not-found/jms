package com.codenotfound.jms.priority;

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
    context = connectionFactory.createContext();
    queue = context.createQueue(queueName);
  }

  public void send(String text) {
    context.createProducer().send(queue, text);

    LOGGER.info("sent '{}' with the default priority", text);
  }

  public void send(String text, int priority) {
    // the priority of the producer, 0 (lowest) to 9 (highest), goes into the JMSPriority header
    context.createProducer().setPriority(priority).send(queue, text);

    LOGGER.info("sent '{}' with priority {}", text, priority);
  }

  @Override
  public void close() {
    context.close();
  }
}
