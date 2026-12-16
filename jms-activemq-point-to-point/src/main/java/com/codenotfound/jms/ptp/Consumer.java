package com.codenotfound.jms.ptp;

import java.time.Duration;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import jakarta.jms.ConnectionFactory;
import jakarta.jms.JMSConsumer;
import jakarta.jms.JMSContext;
import jakarta.jms.JMSException;
import jakarta.jms.Message;

public class Consumer implements AutoCloseable {

  private static final Logger LOGGER = LoggerFactory.getLogger(Consumer.class);

  static final String NO_GREETING = "no greeting";

  private final String name;
  private final JMSContext context;
  private final JMSConsumer consumer;

  public Consumer(String name, ConnectionFactory connectionFactory, String queueName) {
    this.name = name;
    // CLIENT_ACKNOWLEDGE: a message stays ours until we acknowledge it
    context = connectionFactory.createContext(JMSContext.CLIENT_ACKNOWLEDGE);
    consumer = context.createConsumer(context.createQueue(queueName));
  }

  public String getGreeting(Duration timeout, boolean acknowledge) throws JMSException {
    Message message = consumer.receive(timeout.toMillis());
    if (message == null) {
      LOGGER.info("{}: no message received", name);
      return NO_GREETING;
    }

    String text = message.getBody(String.class);
    // the text comes from outside: replace line breaks, so it can't forge log lines
    LOGGER.info("{}: received message with text='{}', redelivered={}", name,
        text.replaceAll("[\r\n]", "_"), message.getJMSRedelivered());

    if (acknowledge) {
      // tells the broker that we processed the message: it removes it from the queue
      context.acknowledge();
    }
    return "Hello " + text + "!";
  }

  @Override
  public void close() {
    context.close();
  }
}
