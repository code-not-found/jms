package com.codenotfound.jms.types;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.time.Duration;
import java.util.List;

import org.apache.activemq.ActiveMQConnectionFactory;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;

import jakarta.jms.JMSContext;
import jakarta.jms.JMSException;

class MessageTypesTest {

  private static final Duration TIMEOUT = Duration.ofSeconds(1);

  private static final Instruction RECEIVE =
      new Instruction(1, 4711, 120, 3, 1_766_000_000_000L);
  private static final Instruction SHIP =
      new Instruction(2, 4711, 20, 3, 1_766_000_060_000L);

  @RegisterExtension
  private static final EmbeddedBroker BROKER = new EmbeddedBroker();

  @Test
  void objectMessageOfAnUntrustedClass() throws JMSException {
    String queue = "object.untrusted.q";
    try (InstructionSender sender = new InstructionSender(BROKER.connectionFactory(), queue);
        InstructionReceiver receiver = new InstructionReceiver(BROKER.connectionFactory(), queue)) {
      sender.sendAsObject(RECEIVE);

      assertThatThrownBy(() -> receiver.receive(TIMEOUT))
          .isInstanceOf(JMSException.class)
          .rootCause()
          .isInstanceOf(ClassNotFoundException.class)
          .hasMessageStartingWith("Forbidden class com.codenotfound.jms.types.Instruction!");

      // receive() acknowledged the message before getObject() failed: it is gone
      assertThat(receiver.receive(TIMEOUT)).isNull();
    }
  }

  @Test
  void objectMessageWithTrustedPackage() throws JMSException {
    String queue = "object.q";
    ActiveMQConnectionFactory trustingFactory = BROKER.connectionFactory();
    trustingFactory.setTrustedPackages(List.of("com.codenotfound.jms.types"));

    try (InstructionSender sender = new InstructionSender(BROKER.connectionFactory(), queue);
        InstructionReceiver receiver = new InstructionReceiver(trustingFactory, queue)) {
      sender.sendAsObject(RECEIVE);

      assertThat(receiver.receive(TIMEOUT)).isEqualTo(RECEIVE);
    }
  }

  @Test
  void mapMessage() throws JMSException {
    String queue = "map.q";
    try (InstructionSender sender = new InstructionSender(BROKER.connectionFactory(), queue);
        InstructionReceiver receiver = new InstructionReceiver(BROKER.connectionFactory(), queue)) {
      sender.sendAsMap(RECEIVE);

      assertThat(receiver.receive(TIMEOUT)).isEqualTo(RECEIVE);
    }
  }

  @Test
  void json() throws JMSException {
    String queue = "json.q";
    try (InstructionSender sender = new InstructionSender(BROKER.connectionFactory(), queue);
        InstructionReceiver receiver = new InstructionReceiver(BROKER.connectionFactory(), queue)) {
      sender.sendAsJson(RECEIVE);

      assertThat(receiver.receive(TIMEOUT)).isEqualTo(RECEIVE);
    }
  }

  @Test
  void unsupportedMessageType() {
    String queue = "bytes.q";
    try (JMSContext context = BROKER.connectionFactory().createContext();
        InstructionReceiver receiver = new InstructionReceiver(BROKER.connectionFactory(), queue)) {
      // a byte[] body becomes a BytesMessage
      context.createProducer().send(context.createQueue(queue), new byte[] {4, 7, 1, 1});

      assertThatThrownBy(() -> receiver.receive(TIMEOUT))
          .isInstanceOf(IllegalArgumentException.class)
          .hasMessageStartingWith("unsupported message: ActiveMQBytesMessage");
    }
  }

  @Test
  void selectOnAProperty() throws JMSException {
    String queue = "selector.q";
    try (InstructionSender sender = new InstructionSender(BROKER.connectionFactory(), queue)) {
      sender.sendAsJson(RECEIVE);
      sender.sendAsJson(SHIP);
    }

    // only interested in shipping instructions
    try (InstructionReceiver shipping =
        new InstructionReceiver(BROKER.connectionFactory(), queue, "instructionType = 2")) {
      assertThat(shipping.receive(TIMEOUT)).isEqualTo(SHIP);
      assertThat(shipping.receive(TIMEOUT)).isNull();
    }

    // the other message is still on the queue, for another consumer
    try (InstructionReceiver all = new InstructionReceiver(BROKER.connectionFactory(), queue)) {
      assertThat(all.receive(TIMEOUT)).isEqualTo(RECEIVE);
    }
  }
}
