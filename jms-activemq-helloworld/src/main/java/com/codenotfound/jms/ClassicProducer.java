package com.codenotfound.jms;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import jakarta.jms.Connection;
import jakarta.jms.ConnectionFactory;
import jakarta.jms.JMSException;
import jakarta.jms.MessageProducer;
import jakarta.jms.Queue;
import jakarta.jms.Session;
import jakarta.jms.TextMessage;

public class ClassicProducer implements AutoCloseable {

  private static final Logger LOGGER = LoggerFactory.getLogger(ClassicProducer.class);

  private final Connection connection;
  private final Session session;
  private final MessageProducer messageProducer;

  public ClassicProducer(ConnectionFactory connectionFactory, String queueName)
      throws JMSException {
    connection = connectionFactory.createConnection();
    session = connection.createSession(false, Session.AUTO_ACKNOWLEDGE);
    Queue queue = session.createQueue(queueName);
    messageProducer = session.createProducer(queue);
  }

  public void sendName(String firstName, String lastName) throws JMSException {
    String text = firstName + " " + lastName;

    TextMessage textMessage = session.createTextMessage(text);
    messageProducer.send(textMessage);

    LOGGER.info("sent message with text='{}'", text);
  }

  @Override
  public void close() throws JMSException {
    // also closes the session and the producer
    connection.close();
  }
}
