package co.gnais.metrics.config;

import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.common.TopicPartition;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.listener.CommonErrorHandler;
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
 * - If DLQ publishing itself fails, the recoverer throws; the record is re-seeked
 *   (no silent data loss) rather than committed/skipped.
 */
@Configuration
public class KafkaConfig {

    @Value("${kafka.topic.orders:orders}")
    private String ordersTopic;

    @Bean
    public CommonErrorHandler errorHandler(KafkaTemplate<String, Object> kafkaTemplate) {
        String dlqTopic = ordersTopic + "-dlq";
        DeadLetterPublishingRecoverer recoverer = new DeadLetterPublishingRecoverer(kafkaTemplate,
                (ConsumerRecord<?, ?> record, Exception exception) ->
                        new TopicPartition(dlqTopic, org.apache.kafka.clients.producer.RecordMetadata.UNKNOWN_PARTITION));
        // Surface a failed DLQ publish as an exception instead of silently continuing.
        recoverer.setFailIfSendResultIsError(true);

        FixedBackOff backOff = new FixedBackOff(1000L, 3L);
        DefaultErrorHandler handler = new DefaultErrorHandler(recoverer, backOff);
        handler.setCommitRecovered(true);
        return handler;
    }
}
