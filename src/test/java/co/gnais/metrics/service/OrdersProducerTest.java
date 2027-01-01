package co.gnais.metrics.service;

import co.gnais.metrics.document.Order;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import org.mockito.Mockito;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.SendResult;

import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.when;

public class OrdersProducerTest {

    @Test
    @SuppressWarnings("unchecked")
    public void should_send_a_new_order_to_the_orders_topic() throws Exception {
        final var kafkaTemplate = Mockito.mock(KafkaTemplate.class);
        final var future = Mockito.mock(CompletableFuture.class);
        final var result = Mockito.mock(SendResult.class);
        final var metadata = Mockito.mock(org.apache.kafka.clients.producer.RecordMetadata.class);
        when(future.get(anyLong(), any(TimeUnit.class))).thenReturn(result);
        when(result.getRecordMetadata()).thenReturn(metadata);
        when(metadata.offset()).thenReturn(42L);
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
