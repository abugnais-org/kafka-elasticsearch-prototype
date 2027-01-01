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
            acknowledgment.acknowledge();
        } catch (Exception e) {
            logger.error("Failed to consume order {}: {}", order, e.getMessage(), e);
            // Do not acknowledge — the message will be redelivered.
            // In production, configure a DeadLetterPublishingRecoverer to send
            // repeatedly-failing messages to a DLQ topic instead of stalling the partition.
            throw new RuntimeException("Failed to consume order", e);
        }
    }

    private void ensureIndexExists() {
        // Elasticsearch's create API is idempotent when op_type=create is used;
        // index_already_exists_exception is safely ignored across instances.
        final var indexOps = elasticsearchOperations.indexOps(Order.class);
        if (!indexOps.exists()) {
            try {
                indexOps.create();
                logger.info("Created orders index");
            } catch (Exception e) {
                // Another instance may have created the index concurrently — that is safe.
                logger.info("Index creation race handled (may already exist): {}", e.getMessage());
            }
        }
    }
}
