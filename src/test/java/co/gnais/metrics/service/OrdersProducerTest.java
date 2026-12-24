package co.gnais.metrics.service;

import co.gnais.metrics.document.Order;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import org.mockito.Mockito;
import org.springframework.kafka.core.KafkaTemplate;

import java.util.concurrent.CompletableFuture;

import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.when;

public class OrdersProducerTest {

    @Test
    @SuppressWarnings("unchecked")
    public void should_send_a_new_order_to_the_orders_topic() throws Exception {
        final var kafkaTemplate = Mockito.mock(KafkaTemplate.class);
        final var future = Mockito.mock(CompletableFuture.class);
        when(future.get()).thenReturn(null);
        when(kafkaTemplate.send(eq("orders"), Mockito.any(Order.class))).thenReturn(future);
        final var producer = new OrdersProducer(kafkaTemplate, "orders");

        final var order = producer.sendOrder();

        Assertions.assertNotNull(order.getId());
        Assertions.assertTrue(order.getTimestamp() > 0);
        final var captor = ArgumentCaptor.forClass(Order.class);
        Mockito.verify(kafkaTemplate).send(eq("orders"), captor.capture());
        Assertions.assertSame(order, captor.getValue());
    }
}
