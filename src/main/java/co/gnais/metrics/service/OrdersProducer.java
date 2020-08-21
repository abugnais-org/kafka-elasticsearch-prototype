package co.gnais.metrics.service;

import co.gnais.metrics.document.Order;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.autoconfigure.kafka.KafkaProperties;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Service;

import java.sql.Time;
import java.time.LocalDateTime;
import java.util.UUID;
import java.util.concurrent.ExecutionException;

@Service
public class OrdersProducer {
    private static final Logger logger = LoggerFactory.getLogger(KafkaProperties.Producer.class);

    private String topic = "orders";

    @Autowired
    private KafkaTemplate<String, Order> kafkaTemplate;

    public void sendMessage(String message) throws ExecutionException, InterruptedException {
        logger.info(String.format("#### -> Producing message -> %s", message));

        Order order = new Order(UUID.randomUUID().toString(), System.currentTimeMillis());
        this.kafkaTemplate.send(topic, order).get();
    }
}
