package co.gnais.metrics.service;

import co.gnais.metrics.document.Order;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Service;
import java.io.IOException;

@Service
public class OrdersConsumer {
    private final Logger logger = LoggerFactory.getLogger(OrdersConsumer.class);

    @KafkaListener(topics = "orders", groupId = "new-consumer-group")
    public void consume(Order order) throws IOException {
        logger.info(String.format("#### -> Consumed message -> %s", order.toString()));
    }
}
