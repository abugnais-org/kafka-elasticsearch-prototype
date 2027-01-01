package co.gnais.metrics.service;

import co.gnais.metrics.document.Order;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.SendResult;
import org.springframework.stereotype.Service;
import org.springframework.util.concurrent.ListenableFuture;
import org.springframework.util.concurrent.ListenableFutureCallback;

import java.util.UUID;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

@Service
public class OrdersProducer {
    private static final Logger logger = LoggerFactory.getLogger(OrdersProducer.class);

    private static final int SEND_TIMEOUT_SECONDS = 10;

    private final KafkaTemplate<String, Order> kafkaTemplate;
    private final String topic;

    public OrdersProducer(KafkaTemplate<String, Order> kafkaTemplate,
                          @Value("${kafka.topic.orders:orders}") String topic) {
        this.kafkaTemplate = kafkaTemplate;
        this.topic = topic;
    }

    public Order sendOrder() {
        final var order = new Order(UUID.randomUUID().toString(), System.currentTimeMillis());
        logger.info("Producing order {} to topic {}", order, topic);
        final var future = kafkaTemplate.send(topic, order);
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
            future.cancel(true);
            throw new IllegalStateException("Timed out sending order to Kafka", e);
        }
        return order;
    }
}
