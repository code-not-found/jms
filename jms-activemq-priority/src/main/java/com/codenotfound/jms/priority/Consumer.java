package com.codenotfound.jms.priority;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import jakarta.jms.ConnectionFactory;
import jakarta.jms.JMSConsumer;
import jakarta.jms.JMSContext;
import jakarta.jms.JMSException;
import jakarta.jms.Message;

public class Consumer implements AutoCloseable {

  private static final Logger LOGGER = LoggerFactory.getLogger(Consumer.class);

  private final JMSContext context;
  private final JMSConsumer consumer;

  public Consumer(ConnectionFactory connectionFactory, String queueName) {
    context = connectionFactory.createContext();
    consumer = context.createConsumer(context.createQueue(queueName));
  }

  /**
   * Receives messages until none arrives within the timeout, and returns their texts in the order
   * they arrived.
   */
  public List<String> receiveAll(Duration timeout) throws JMSException {
    List<String> texts = new ArrayList<>();
    Message message;
    while ((message = consumer.receive(timeout.toMillis())) != null) {
      String text = message.getBody(String.class);
      // the text comes from outside: replace line breaks, so it can't forge log lines
      LOGGER.info("received '{}' with priority {}", text.replaceAll("[\r\n]", "_"),
          message.getJMSPriority());
      texts.add(text);
    }
    return texts;
  }

  @Override
  public void close() {
    context.close();
  }
}
