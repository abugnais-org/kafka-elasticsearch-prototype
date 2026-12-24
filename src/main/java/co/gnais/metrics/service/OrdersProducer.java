package co.gnais.metrics.service;

import co.gnais.metrics.document.Order;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Service;

import java.util.UUID;
import java.util.concurrent.ExecutionException;

@Service
public class OrdersProducer {
    private static final Logger logger = LoggerFactory.getLogger(OrdersProducer.class);

    private final KafkaTemplate<String, Order> kafkaTemplate;
    private final String topic;

    public OrdersProducer(KafkaTemplate<String, Order> kafkaTemplate,
                          @Value("${kafka.topic.orders:orders}") String topic) {
        this.kafkaTemplate = kafkaTemplate;
        this.topic = topic;
    }

    public Order sendOrder() throws ExecutionException, InterruptedException {
        final var order = new Order(UUID.randomUUID().toString(), System.currentTimeMillis());
        logger.info("Producing order {} to topic {}", order, topic);
        kafkaTemplate.send(topic, order).get();
        return order;
    }
}
