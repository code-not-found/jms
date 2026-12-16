package com.codenotfound.jms.types;

import java.util.Map;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import jakarta.jms.ConnectionFactory;
import jakarta.jms.JMSContext;
import jakarta.jms.JMSProducer;
import jakarta.jms.Queue;
import tools.jackson.databind.json.JsonMapper;

public class InstructionSender implements AutoCloseable {

  private static final Logger LOGGER = LoggerFactory.getLogger(InstructionSender.class);

  private final JsonMapper jsonMapper = JsonMapper.builder().build();
  private final JMSContext context;
  private final Queue queue;

  public InstructionSender(ConnectionFactory connectionFactory, String queueName) {
    context = connectionFactory.createContext();
    queue = context.createQueue(queueName);
  }

  /** Sends the instruction as an ObjectMessage: the record in Java serialization. */
  public void sendAsObject(Instruction instruction) {
    producer(instruction).send(queue, instruction);
    LOGGER.info("sent {} as ObjectMessage", instruction);
  }

  /** Sends the instruction as a MapMessage: one entry per field. */
  public void sendAsMap(Instruction instruction) {
    Map<String, Object> map = Map.of(
        "instructionType", instruction.instructionType(),
        "productCode", instruction.productCode(),
        "quantity", instruction.quantity(),
        "unitOfMeasure", instruction.unitOfMeasure(),
        "timestamp", instruction.timestamp());
    producer(instruction).send(queue, map);
    LOGGER.info("sent {} as MapMessage", instruction);
  }

  /** Sends the instruction as a TextMessage with JSON text. */
  public void sendAsJson(Instruction instruction) {
    String json = jsonMapper.writeValueAsString(instruction);
    producer(instruction).send(queue, json);
    LOGGER.info("sent {} as TextMessage with JSON", json);
  }

  private JMSProducer producer(Instruction instruction) {
    // a property travels next to the body: consumers can read or select on it without the body
    return context.createProducer().setProperty("instructionType", instruction.instructionType());
  }

  @Override
  public void close() {
    context.close();
  }
}
