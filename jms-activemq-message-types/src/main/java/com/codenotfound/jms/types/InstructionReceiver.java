package com.codenotfound.jms.types;

import java.time.Duration;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import jakarta.jms.ConnectionFactory;
import jakarta.jms.JMSConsumer;
import jakarta.jms.JMSContext;
import jakarta.jms.JMSException;
import jakarta.jms.MapMessage;
import jakarta.jms.Message;
import jakarta.jms.ObjectMessage;
import jakarta.jms.TextMessage;
import tools.jackson.databind.json.JsonMapper;

public class InstructionReceiver implements AutoCloseable {

  private static final Logger LOGGER = LoggerFactory.getLogger(InstructionReceiver.class);

  private final JsonMapper jsonMapper = JsonMapper.builder().build();
  private final JMSContext context;
  private final JMSConsumer consumer;

  public InstructionReceiver(ConnectionFactory connectionFactory, String queueName) {
    this(connectionFactory, queueName, null);
  }

  /**
   * Receives only the messages that match the selector, for example "instructionType = 2".
   */
  public InstructionReceiver(ConnectionFactory connectionFactory, String queueName,
      String messageSelector) {
    context = connectionFactory.createContext();
    consumer = context.createConsumer(context.createQueue(queueName), messageSelector);
  }

  /**
   * Returns the next instruction, or null if none arrived within the timeout.
   */
  public Instruction receive(Duration timeout) throws JMSException {
    Message message = consumer.receive(timeout.toMillis());
    if (message == null) {
      return null;
    }

    Instruction instruction = switch (message) {
      case ObjectMessage objectMessage -> (Instruction) objectMessage.getObject();
      case MapMessage mapMessage -> new Instruction(
          mapMessage.getInt("instructionType"),
          mapMessage.getInt("productCode"),
          mapMessage.getInt("quantity"),
          mapMessage.getInt("unitOfMeasure"),
          mapMessage.getLong("timestamp"));
      case TextMessage textMessage -> jsonMapper.readValue(textMessage.getText(), Instruction.class);
      default -> throw new IllegalArgumentException("unsupported message: " + message);
    };

    LOGGER.info("received {} from a {} with property instructionType={}", instruction,
        message.getClass().getSimpleName(), message.getIntProperty("instructionType"));
    return instruction;
  }

  @Override
  public void close() {
    context.close();
  }
}
