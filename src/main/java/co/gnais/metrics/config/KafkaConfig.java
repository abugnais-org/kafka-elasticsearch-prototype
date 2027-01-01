package co.gnais.metrics.config;

import co.gnais.metrics.serializer.DlqSerializer;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.StringSerializer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.DisposableBean;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.autoconfigure.kafka.KafkaProperties;
import org.springframework.boot.ssl.SslBundles;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.config.TopicBuilder;
import org.springframework.kafka.core.DefaultKafkaProducerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.listener.CommonErrorHandler;
import org.springframework.kafka.listener.ConsumerRecordRecoverer;
import org.springframework.kafka.listener.DeadLetterPublishingRecoverer;
import org.springframework.kafka.listener.DefaultErrorHandler;
import org.springframework.util.backoff.FixedBackOff;

import java.util.Map;

/**
 * Kafka error-handling configuration.
 *
 * Bounded retry policy: a message that fails consumption is retried up to 3 times
 * with a fixed 1-second back-off. If it still fails, the
 * {@link DeadLetterPublishingRecoverer} publishes it to a DLQ topic so the
 * partition can make progress instead of being stalled by a poison-pill message.
 *
 * Notes:
 * - Listener ack-mode is container-managed ({@code record}); recovered offsets are
 *   committed by the container ({@code setCommitRecovered(true)}).
 * - A dedicated DLQ producer with {@link DlqSerializer} is used so both raw
 *   {@code byte[]} payloads (deserialization failures) and {@code Order} payloads
 *   can be published.
 * - If DLQ publishing itself fails, the recoverer throws; the record is re-seeked
 *   (no silent data loss) rather than committed/skipped.
 */
@Configuration
public class KafkaConfig {

    private static final Logger logger = LoggerFactory.getLogger(KafkaConfig.class);

    private final String ordersTopic;
    private final int dlqPartitions;
    private final int dlqReplicas;

    public KafkaConfig(
            @Value("${kafka.topic.orders:orders}") String ordersTopic,
            @Value("${kafka.dlq.partitions:1}") int dlqPartitions,
            @Value("${kafka.dlq.replicas:-1}") int dlqReplicas) {
        this.ordersTopic = ordersTopic;
        this.dlqPartitions = dlqPartitions;
        this.dlqReplicas = dlqReplicas;
    }

    /**
     * Owns the dedicated DLQ producer and closes it on context shutdown.
     */
    public static class DlqPublisher implements DisposableBean {
        private final DefaultKafkaProducerFactory<String, Object> producerFactory;
        private final KafkaTemplate<String, Object> kafkaTemplate;

        public DlqPublisher(Map<String, Object> producerProps) {
            this.producerFactory = new DefaultKafkaProducerFactory<>(producerProps);
            this.kafkaTemplate = new KafkaTemplate<>(producerFactory);
        }

        public KafkaTemplate<String, Object> template() {
            return kafkaTemplate;
        }

        @Override
        public void destroy() {
            producerFactory.destroy();
        }
    }

    @Bean
    public DlqPublisher dlqPublisher(KafkaProperties kafkaProperties,
                                     ObjectProvider<SslBundles> sslBundles) {
        Map<String, Object> producerProps =
                kafkaProperties.buildProducerProperties(sslBundles.getIfAvailable());
        producerProps.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
        producerProps.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, DlqSerializer.class);
        return new DlqPublisher(producerProps);
    }

    @Bean
    public CommonErrorHandler errorHandler(DlqPublisher dlqPublisher) {
        String dlqTopic = ordersTopic + "-dlq";

        DeadLetterPublishingRecoverer dlqr = new DeadLetterPublishingRecoverer(dlqPublisher.template(),
                (ConsumerRecord<?, ?> record, Exception exception) ->
                        new TopicPartition(dlqTopic, org.apache.kafka.clients.producer.RecordMetadata.UNKNOWN_PARTITION));
        // Surface a failed DLQ publish as an exception instead of silently continuing.
        dlqr.setFailIfSendResultIsError(true);

        ConsumerRecordRecoverer loggedRecoverer = (record, ex) -> {
            logger.error("Record {} failed after retries; publishing to DLQ topic {}", record, dlqTopic, ex);
            dlqr.accept(record, ex);
        };

        FixedBackOff backOff = new FixedBackOff(1000L, 3L);
        DefaultErrorHandler handler = new DefaultErrorHandler(loggedRecoverer, backOff);
        handler.setCommitRecovered(true);
        return handler;
    }

    /**
     * Declaratively provision the DLQ topic (so DLQ publishing does not depend on
     * broker-side auto topic creation). Replicas default to the broker default when
     * {@code kafka.dlq.replicas} is not set.
     */
    @Bean
    public org.apache.kafka.clients.admin.NewTopic ordersDlqTopic() {
        var builder = TopicBuilder.name(ordersTopic + "-dlq").partitions(dlqPartitions);
        if (dlqReplicas > 0) {
            builder.replicas(dlqReplicas);
        }
        return builder.build();
    }
}
