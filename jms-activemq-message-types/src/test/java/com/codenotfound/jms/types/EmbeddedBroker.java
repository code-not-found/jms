package com.codenotfound.jms.types;

import org.apache.activemq.ActiveMQConnectionFactory;
import org.apache.activemq.broker.BrokerService;
import org.apache.activemq.broker.TransportConnector;
import org.junit.jupiter.api.extension.AfterAllCallback;
import org.junit.jupiter.api.extension.BeforeAllCallback;
import org.junit.jupiter.api.extension.ExtensionContext;

/**
 * Starts an ActiveMQ broker before the tests of a class and stops it afterwards.
 */
class EmbeddedBroker implements BeforeAllCallback, AfterAllCallback {

  private BrokerService broker;
  private String brokerUrl;

  @Override
  public void beforeAll(ExtensionContext extensionContext) throws Exception {
    broker = new BrokerService();
    // keep the messages in memory and don't register MBeans
    broker.setPersistent(false);
    broker.setUseJmx(false);
    // port 0: listen on a free port, so the test never clashes with a running broker
    TransportConnector connector = broker.addConnector("tcp://localhost:0");
    broker.start();
    broker.waitUntilStarted();

    brokerUrl = connector.getPublishableConnectString();
  }

  @Override
  public void afterAll(ExtensionContext extensionContext) throws Exception {
    broker.stop();
    broker.waitUntilStopped();
  }

  /**
   * A new connection factory with the default settings for every call, so a test can change it.
   */
  ActiveMQConnectionFactory connectionFactory() {
    return new ActiveMQConnectionFactory(brokerUrl);
  }
}
