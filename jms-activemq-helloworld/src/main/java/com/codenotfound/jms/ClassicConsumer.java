package com.codenotfound.jms;

import java.time.Duration;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import jakarta.jms.Connection;
import jakarta.jms.ConnectionFactory;
import jakarta.jms.JMSException;
import jakarta.jms.Message;
import jakarta.jms.MessageConsumer;
import jakarta.jms.Queue;
import jakarta.jms.Session;
import jakarta.jms.TextMessage;

public class ClassicConsumer implements AutoCloseable {

  private static final Logger LOGGER = LoggerFactory.getLogger(ClassicConsumer.class);

  private final Connection connection;
  private final Session session;
  private final MessageConsumer messageConsumer;

  public ClassicConsumer(ConnectionFactory connectionFactory, String queueName)
      throws JMSException {
    connection = connectionFactory.createConnection();
    session = connection.createSession(false, Session.AUTO_ACKNOWLEDGE);
    Queue queue = session.createQueue(queueName);
    messageConsumer = session.createConsumer(queue);

    // without start() the consumer never receives a message
    connection.start();
  }

  public String getGreeting(Duration timeout) throws JMSException {
    Message message = messageConsumer.receive(timeout.toMillis());

    String greeting = Consumer.NO_GREETING;
    if (message instanceof TextMessage textMessage) {
      greeting = "Hello " + textMessage.getText() + "!";
    }
    // the text comes from outside: replace line breaks, so it can't forge log lines
    LOGGER.info("greeting='{}'", greeting.replaceAll("[\r\n]", "_"));
    return greeting;
  }

  @Override
  public void close() throws JMSException {
    // also closes the session and the consumer
    connection.close();
  }
}
