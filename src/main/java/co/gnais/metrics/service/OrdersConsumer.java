package co.gnais.metrics.service;

import co.gnais.metrics.document.Order;
import co.gnais.metrics.repository.OrderRepository;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.data.elasticsearch.core.ElasticsearchOperations;
import org.springframework.kafka.annotation.KafkaListener;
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
    public void consume(Order order) {
        Objects.requireNonNull(order, "order consumed from Kafka must not be null");
        logger.info("Consumed message -> {}", order);
        ensureIndexExists();
        orderRepository.save(order);
    }

    private synchronized void ensureIndexExists() {
        final var indexOps = elasticsearchOperations.indexOps(Order.class);
        if (!indexOps.exists()) {
            indexOps.create();
            logger.info("Created orders index");
        }
    }
}
