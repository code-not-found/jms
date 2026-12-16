package com.codenotfound.jms.pubsub;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import jakarta.jms.ConnectionFactory;
import jakarta.jms.JMSContext;
import jakarta.jms.Topic;

public class Publisher implements AutoCloseable {

  private static final Logger LOGGER = LoggerFactory.getLogger(Publisher.class);

  private final JMSContext context;
  private final Topic topic;

  public Publisher(ConnectionFactory connectionFactory, String topicName) {
    context = connectionFactory.createContext();
    topic = context.createTopic(topicName);
  }

  public void sendName(String firstName, String lastName) {
    String text = firstName + " " + lastName;
    context.createProducer().send(topic, text);

    LOGGER.info("published message with text='{}'", text);
  }

  @Override
  public void close() {
    context.close();
  }
}
