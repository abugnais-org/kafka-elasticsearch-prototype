package co.gnais.metrics.service;

import co.gnais.metrics.document.Order;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Service;

import java.util.UUID;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

@Service
public class OrdersProducer {
    private static final Logger logger = LoggerFactory.getLogger(OrdersProducer.class);

    private static final int SEND_TIMEOUT_SECONDS = 15;

    private final KafkaTemplate<String, Order> kafkaTemplate;
    private final String topic;

    public OrdersProducer(KafkaTemplate<String, Order> kafkaTemplate,
                          @Value("${kafka.topic.orders:orders}") String topic) {
        this.kafkaTemplate = kafkaTemplate;
        this.topic = topic;
    }

    public Order sendOrder() {
        return sendOrder(UUID.randomUUID().toString());
    }

    private static final int MAX_ID_BYTES = 512;

    /**
     * Produce an order using {@code idempotencyKey} as the order id. Callers that
     * retry the HTTP request with the same key reuse the same document id, so the
     * Elasticsearch {@code save} overwrites rather than duplicating the order.
     */
    public Order sendOrder(String idempotencyKey) {
        if (idempotencyKey == null || idempotencyKey.isBlank()
                || idempotencyKey.getBytes(java.nio.charset.StandardCharsets.UTF_8).length > MAX_ID_BYTES) {
            throw new IllegalArgumentException(
                    "idempotencyKey must be non-blank and at most " + MAX_ID_BYTES + " bytes");
        }
        final var order = new Order(idempotencyKey, System.currentTimeMillis());
        logger.info("Producing order {} to topic {}", order, topic);
        // Use the order id as the record key so retries sharing an Idempotency-Key
        // are ordered on the same partition and the topic is compaction-friendly.
        final var future = kafkaTemplate.send(topic, order.getId(), order);
        try {
            final var result = future.get(SEND_TIMEOUT_SECONDS, TimeUnit.SECONDS);
            logger.debug("Order {} sent to topic {} (offset={})", order, topic, result.getRecordMetadata().offset());
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            logger.error("Interrupted while sending order {} to topic {}", order, topic, e);
            throw new IllegalStateException("Interrupted while sending order to Kafka", e);
        } catch (ExecutionException e) {
            logger.error("Failed to send order {} to topic {}", order, topic, e);
            throw new IllegalStateException("Failed to send order to Kafka", e);
        } catch (TimeoutException e) {
            logger.error("Timed out sending order {} to topic {} after {}s", order, topic, SEND_TIMEOUT_SECONDS, e);
            // The outcome is ambiguous: the broker may still append this record.
            // Idempotence only deduplicates internal producer retries of the same
            // record. Surface the failure (HTTP 500); a client retry is only safe
            // when it reuses the same Idempotency-Key (same order id -> ES save
            // overwrites). Cancelling cannot recall an in-flight send.
            future.cancel(true);
            throw new IllegalStateException("Timed out sending order to Kafka (outcome unknown)", e);
        }
        return order;
    }
}
