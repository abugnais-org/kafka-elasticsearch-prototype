package co.gnais.metrics.service;

import co.gnais.metrics.document.Order;
import co.gnais.metrics.repository.OrderRepository;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.data.elasticsearch.core.ElasticsearchOperations;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Service;

import java.util.Objects;
import java.util.concurrent.atomic.AtomicBoolean;

@Service
public class OrdersConsumer {
    private static final Logger logger = LoggerFactory.getLogger(OrdersConsumer.class);

    private final OrderRepository orderRepository;
    private final ElasticsearchOperations elasticsearchOperations;
    // Once the index has been confirmed present, skip the per-message exists() round-trip.
    private final AtomicBoolean indexEnsured = new AtomicBoolean(false);

    public OrdersConsumer(OrderRepository orderRepository, ElasticsearchOperations elasticsearchOperations) {
        this.orderRepository = orderRepository;
        this.elasticsearchOperations = elasticsearchOperations;
    }

    /**
     * Ack semantics are container-managed ({@code spring.kafka.listener.ack-mode: record}).
     * On success the container commits the offset after this method returns. On failure
     * the configured DefaultErrorHandler retries per its FixedBackOff policy and then
     * invokes the DeadLetterPublishingRecoverer (which commits the recovered offset).
     */
    @KafkaListener(topics = "${kafka.topic.orders:orders}", groupId = "metrics-consumer")
    public void consume(Order order) {
        Objects.requireNonNull(order, "order consumed from Kafka must not be null");
        logger.info("Consumed message -> {}", order);
        ensureIndexExists();
        orderRepository.save(order);
    }

    private boolean isAlreadyExists(Throwable t) {
        for (Throwable cur = t; cur != null; cur = cur.getCause()) {
            var message = cur.getMessage();
            if (message != null && (message.contains("index_already_exists_exception")
                    || message.contains("resource_already_exists_exception"))) {
                return true;
            }
            if (cur.getClass().getSimpleName().contains("AlreadyExists")) {
                return true;
            }
        }
        return false;
    }

    private void ensureIndexExists() {
        if (indexEnsured.get()) {
            return;
        }
        final var indexOps = elasticsearchOperations.indexOps(Order.class);
        if (indexOps.exists()) {
            indexEnsured.set(true);
            return;
        }
        try {
            indexOps.create();
            logger.info("Created orders index");
            indexEnsured.set(true);
        } catch (Exception e) {
            if (isAlreadyExists(e)) {
                // Another instance created the index concurrently — that is safe.
                logger.info("Index already exists (concurrent creation), continuing: {}", e.getMessage());
                indexEnsured.set(true);
            } else {
                // Real failure (cluster unavailable, bad mapping, permissions...):
                // rethrow so the error handler retries/escalates.
                throw e;
            }
        }
    }
}
