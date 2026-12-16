package com.codenotfound.jms.priority;

import org.apache.activemq.ActiveMQConnectionFactory;
import org.apache.activemq.broker.BrokerService;
import org.apache.activemq.broker.TransportConnector;
import org.apache.activemq.broker.region.policy.PolicyEntry;
import org.apache.activemq.broker.region.policy.PolicyMap;
import org.junit.jupiter.api.extension.AfterAllCallback;
import org.junit.jupiter.api.extension.BeforeAllCallback;
import org.junit.jupiter.api.extension.ExtensionContext;

import jakarta.jms.ConnectionFactory;

/**
 * Starts an ActiveMQ broker before the tests of a class and stops it afterwards.
 */
class EmbeddedBroker implements BeforeAllCallback, AfterAllCallback {

  private final boolean prioritizedMessages;
  private BrokerService broker;
  private ConnectionFactory connectionFactory;

  /**
   * @param prioritizedMessages whether the queues of the broker deliver messages by priority
   */
  EmbeddedBroker(boolean prioritizedMessages) {
    this.prioritizedMessages = prioritizedMessages;
  }

  @Override
  public void beforeAll(ExtensionContext extensionContext) throws Exception {
    broker = new BrokerService();
    // keep the messages in memory and don't register MBeans
    broker.setPersistent(false);
    broker.setUseJmx(false);
    if (prioritizedMessages) {
      // a policy for all queues (">" is a wildcard): keep the pending messages sorted by priority
      PolicyEntry policy = new PolicyEntry();
      policy.setQueue(">");
      policy.setPrioritizedMessages(true);
      PolicyMap policyMap = new PolicyMap();
      policyMap.setDefaultEntry(policy);
      broker.setDestinationPolicy(policyMap);
    }
    // port 0: listen on a free port, so the test never clashes with a running broker
    TransportConnector connector = broker.addConnector("tcp://localhost:0");
    broker.start();
    broker.waitUntilStarted();

    connectionFactory = new ActiveMQConnectionFactory(connector.getPublishableConnectString());
  }

  @Override
  public void afterAll(ExtensionContext extensionContext) throws Exception {
    broker.stop();
    broker.waitUntilStopped();
  }

  ConnectionFactory connectionFactory() {
    return connectionFactory;
  }
}
