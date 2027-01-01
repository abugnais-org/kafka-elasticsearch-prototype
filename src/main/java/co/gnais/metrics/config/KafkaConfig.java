package co.gnais.metrics.config;

import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.listener.CommonErrorHandler;
import org.springframework.kafka.listener.DefaultErrorHandler;
import org.springframework.kafka.listener.adapters.DeadLetterPublishingRecoverer;
import org.springframework.util.backoff.FixedBackOff;

/**
 * Kafka error-handling configuration.
 *
 * Bounded retry policy: a message that fails consumption is retried up to 3 times
 * with a fixed 1-second back-off. If it still fails, the
 * {@link DeadLetterPublishingRecoverer} publishes it to a DLQ topic so the
 * partition can make progress instead of being stalled by a poison-pill message.
 */
@Configuration
public class KafkaConfig {

    @Value("${kafka.topic.orders:orders}")
    private String ordersTopic;

    @Bean
    public CommonErrorHandler errorHandler(KafkaTemplate<String, Object> kafkaTemplate) {
        String dlqTopic = ordersTopic + "-dlq";
        DeadLetterPublishingRecoverer recoverer =
                new DeadLetterPublishingRecoverer(kafkaTemplate,
                        (record, exception) -> org.apache.kafka.clients.producer.ProducerRecord.class.cast(
                                new org.apache.kafka.clients.producer.ProducerRecord<>(dlqTopic,
                                        record.key(), record.value())));
        FixedBackOff backOff = new FixedBackOff(1000L, 3L);
        return new DefaultErrorHandler(recoverer, backOff);
    }
}
