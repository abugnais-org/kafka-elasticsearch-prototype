package co.gnais.metrics.config;

import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.common.TopicPartition;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.listener.CommonErrorHandler;
import org.springframework.kafka.listener.ConsumerRecordRecoverer;
import org.springframework.kafka.listener.DeadLetterPublishingRecoverer;
import org.springframework.kafka.listener.DefaultErrorHandler;
import org.springframework.util.backoff.FixedBackOff;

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
 * - If DLQ publishing itself fails (e.g. the topic cannot be auto-created), the
 *   fallback logs and skips the record after the retries are exhausted, rather
 *   than re-seeking and stalling the partition.
 */
@Configuration
public class KafkaConfig {

    private static final Logger logger = LoggerFactory.getLogger(KafkaConfig.class);

    @Value("${kafka.topic.orders:orders}")
    private String ordersTopic;

    @Bean
    public CommonErrorHandler errorHandler(KafkaTemplate<String, Object> kafkaTemplate) {
        String dlqTopic = ordersTopic + "-dlq";
        DeadLetterPublishingRecoverer dlqr = new DeadLetterPublishingRecoverer(kafkaTemplate,
                (ConsumerRecord<?, ?> record, Exception exception) ->
                        new TopicPartition(dlqTopic, org.apache.kafka.clients.producer.RecordMetadata.UNKNOWN_PARTITION));
        dlqr.setFailIfSendResultIsError(true);

        ConsumerRecordRecoverer recoverer = (record, ex) -> {
            try {
                dlqr.accept(record, ex);
            } catch (Exception publishEx) {
                // Last resort: never let a failing DLQ stall the partition forever.
                logger.error("Failed to publish record {} to DLQ topic {}; skipping after retries exhausted",
                        record, dlqTopic, publishEx);
            }
        };

        FixedBackOff backOff = new FixedBackOff(1000L, 3L);
        DefaultErrorHandler handler = new DefaultErrorHandler(recoverer, backOff);
        handler.setCommitRecovered(true);
        return handler;
    }
}
