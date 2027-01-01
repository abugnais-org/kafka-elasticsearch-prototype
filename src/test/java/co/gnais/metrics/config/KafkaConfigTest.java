package co.gnais.metrics.config;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.springframework.boot.autoconfigure.kafka.KafkaProperties;
import org.springframework.kafka.listener.DefaultErrorHandler;

public class KafkaConfigTest {

    @Test
    public void should_build_default_error_handler_with_dlq_recoverer() {
        KafkaConfig config = new KafkaConfig("orders", 1, -1);
        KafkaProperties props = new KafkaProperties();
        // No SslBundles available in unit test.
        KafkaConfig.DlqPublisher publisher = config.dlqPublisher(props, new org.springframework.beans.factory.support.DefaultListableBeanFactory().getBeanProvider(org.springframework.boot.ssl.SslBundles.class));
        var handler = config.errorHandler(publisher);

        Assertions.assertInstanceOf(DefaultErrorHandler.class, handler);
        publisher.destroy();
    }

    @Test
    public void should_provision_dlq_topic_with_configurable_partitions_and_default_replicas() {
        KafkaConfig config = new KafkaConfig("orders", 3, -1);
        var topic = config.ordersDlqTopic();
        Assertions.assertEquals("orders-dlq", topic.name());
        Assertions.assertEquals(3, topic.numPartitions());
        // -1 means "use broker default" (replicas not overridden).
        Assertions.assertEquals(-1, topic.replicationFactor());
    }

    @Test
    public void should_use_configured_replicas_when_positive() {
        KafkaConfig config = new KafkaConfig("orders", 1, 2);
        var topic = config.ordersDlqTopic();
        Assertions.assertEquals(2, topic.replicationFactor());
    }
}
