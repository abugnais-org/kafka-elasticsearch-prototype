package co.gnais.metrics.service;

import co.gnais.metrics.document.Order;
import co.gnais.metrics.repository.OrderRepository;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.data.elasticsearch.core.ElasticsearchOperations;

import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.support.Acknowledgment;
import org.springframework.stereotype.Service;

import java.util.Objects;

@Service
public class OrdersConsumer {
    private static final Logger logger = LoggerFactory.getLogger(OrdersConsumer.class);

    private final OrderRepository orderRepository;
    private final ElasticsearchOperations elasticsearchOperations;

    public OrdersConsumer(OrderRepository orderRepository, ElasticsearchOperations elasticsearchOperations) {
        this.orderRepository = orderRepository;
        this.elasticsearchOperations = elasticsearchOperations;
    }

    @KafkaListener(topics = "${kafka.topic.orders:orders}", groupId = "metrics-consumer")
    public void consume(Order order, Acknowledgment acknowledgment) {
        try {
            Objects.requireNonNull(order, "order consumed from Kafka must not be null");
            logger.info("Consumed message -> {}", order);
            ensureIndexExists();
            orderRepository.save(order);
        } catch (Exception e) {
            logger.error("Failed to consume order {}: {}", order, e.getMessage(), e);
            // Do not acknowledge here. The configured DefaultErrorHandler retries
            // per its FixedBackOff policy and only then invokes the
            // DeadLetterPublishingRecoverer to send the record to the DLQ topic.
            throw new RuntimeException("Failed to consume order", e);
        }
        // Acknowledge outside the consumption try-block so a commit failure
        // (e.g. CommitFailedException after a rebalance) does not trigger a
        // retry/DLQ entry for an order already saved to Elasticsearch.
        acknowledgment.acknowledge();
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
        final var indexOps = elasticsearchOperations.indexOps(Order.class);
        if (!indexOps.exists()) {
            try {
                indexOps.create();
                logger.info("Created orders index");
            } catch (Exception e) {
                if (isAlreadyExists(e)) {
                    // Another instance created the index concurrently — that is safe.
                    logger.info("Index already exists (concurrent creation), continuing: {}", e.getMessage());
                } else {
                    // Real failure (cluster unavailable, bad mapping, permissions...):
                    // rethrow so the error handler retries/escalates.
                    throw e;
                }
            }
        }
    }
}
