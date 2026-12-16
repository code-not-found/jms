package com.codenotfound.jms.pubsub;

import java.time.Duration;

import jakarta.jms.ConnectionFactory;
import jakarta.jms.JMSConsumer;
import jakarta.jms.JMSContext;

public class DurableSubscriber implements AutoCloseable {

  private final String clientId;
  private final String subscriptionName;
  private final JMSContext context;
  private final JMSConsumer consumer;

  public DurableSubscriber(ConnectionFactory connectionFactory, String clientId, String topicName,
      String subscriptionName) {
    this.clientId = clientId;
    this.subscriptionName = subscriptionName;
    context = connectionFactory.createContext();
    // the client ID and the subscription name together identify the durable subscription
    context.setClientID(clientId);
    // creates the subscription, or reconnects to it if it already exists
    consumer = context.createDurableConsumer(context.createTopic(topicName), subscriptionName);
  }

  public String getGreeting(Duration timeout) {
    return Subscriber.greeting(clientId, consumer.receiveBody(String.class, timeout.toMillis()));
  }

  /**
   * Deletes the subscription: the broker stops keeping messages for it.
   */
  public void unsubscribe() {
    // a subscription can only be deleted when no consumer uses it
    consumer.close();
    context.unsubscribe(subscriptionName);
  }

  /**
   * Disconnects, but keeps the subscription: the broker keeps the messages until we come back.
   */
  @Override
  public void close() {
    context.close();
  }
}
