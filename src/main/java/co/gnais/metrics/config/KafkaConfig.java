package co.gnais.metrics.config;

import co.gnais.metrics.serializer.DlqSerializer;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.StringSerializer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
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
 * - {@code setCommitRecovered(true)} commits the offset of a DLQ-recovered record
 *   so it is not redelivered (and re-published to the DLQ) on restart.
 * - A dedicated DLQ producer with {@link DlqSerializer} is used so both raw
 *   {@code byte[]} payloads (deserialization failures) and {@code Order} payloads
 *   can be published.
 * - If DLQ publishing itself fails, the recoverer throws; the record is re-seeked
 *   (no silent data loss) rather than committed/skipped.
 */
@Configuration
public class KafkaConfig {

    private static final Logger logger = LoggerFactory.getLogger(KafkaConfig.class);

    @Value("${kafka.topic.orders:orders}")
    private String ordersTopic;

    @Bean
    public CommonErrorHandler errorHandler(
            KafkaProperties kafkaProperties,
            ObjectProvider<SslBundles> sslBundles) {
        String dlqTopic = ordersTopic + "-dlq";

        Map<String, Object> producerProps = kafkaProperties.buildProducerProperties(sslBundles.getIfAvailable());
        producerProps.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
        producerProps.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, DlqSerializer.class);
        KafkaTemplate<String, Object> dlqTemplate =
                new KafkaTemplate<>(new DefaultKafkaProducerFactory<>(producerProps));

        DeadLetterPublishingRecoverer dlqr = new DeadLetterPublishingRecoverer(dlqTemplate,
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
     * broker-side auto topic creation).
     */
    @Bean
    public org.apache.kafka.clients.admin.NewTopic ordersDlqTopic() {
        return TopicBuilder.name(ordersTopic + "-dlq")
                .partitions(1)
                .replicas(1)
                .build();
    }
}
