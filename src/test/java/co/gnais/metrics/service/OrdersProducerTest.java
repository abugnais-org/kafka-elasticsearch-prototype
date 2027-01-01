package co.gnais.metrics.service;

import co.gnais.metrics.document.Order;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import org.mockito.Mockito;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.SendResult;

import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.anyString;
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
        when(kafkaTemplate.send(eq("orders"), Mockito.anyString(), Mockito.any(Order.class))).thenReturn(future);
        final var producer = new OrdersProducer(kafkaTemplate, "orders");

        final var order = producer.sendOrder();

        Assertions.assertNotNull(order.getId());
        Assertions.assertTrue(order.getTimestamp() > 0);
        final var captor = ArgumentCaptor.forClass(Order.class);
        Mockito.verify(kafkaTemplate).send(eq("orders"), anyString(), captor.capture());
        Assertions.assertSame(order, captor.getValue());
    }

    @Test
    @SuppressWarnings("unchecked")
    public void should_throw_and_cancel_future_on_timeout() throws Exception {
        final var kafkaTemplate = Mockito.mock(KafkaTemplate.class);
        final var future = Mockito.mock(CompletableFuture.class);
        when(future.get(anyLong(), any(TimeUnit.class))).thenThrow(new TimeoutException("timed out"));
        when(kafkaTemplate.send(eq("orders"), Mockito.anyString(), Mockito.any(Order.class))).thenReturn(future);
        final var producer = new OrdersProducer(kafkaTemplate, "orders");

        Assertions.assertThrows(IllegalStateException.class, producer::sendOrder);

        Mockito.verify(future).cancel(true);
    }

    @Test
    @SuppressWarnings("unchecked")
    public void should_throw_on_broker_failure() throws Exception {
        final var kafkaTemplate = Mockito.mock(KafkaTemplate.class);
        final var future = Mockito.mock(CompletableFuture.class);
        when(future.get(anyLong(), any(TimeUnit.class)))
                .thenThrow(new ExecutionException(new RuntimeException("broker down")));
        when(kafkaTemplate.send(eq("orders"), Mockito.anyString(), Mockito.any(Order.class))).thenReturn(future);
        final var producer = new OrdersProducer(kafkaTemplate, "orders");

        Assertions.assertThrows(IllegalStateException.class, producer::sendOrder);
    }

    @Test
    @SuppressWarnings("unchecked")
    public void should_restore_interrupt_flag_on_interrupted() throws Exception {
        final var kafkaTemplate = Mockito.mock(KafkaTemplate.class);
        final var future = Mockito.mock(CompletableFuture.class);
        when(future.get(anyLong(), any(TimeUnit.class))).thenThrow(new InterruptedException("interrupted"));
        when(kafkaTemplate.send(eq("orders"), Mockito.anyString(), Mockito.any(Order.class))).thenReturn(future);
        final var producer = new OrdersProducer(kafkaTemplate, "orders");

        try {
            Assertions.assertThrows(IllegalStateException.class, producer::sendOrder);
            Assertions.assertTrue(Thread.currentThread().isInterrupted());
        } finally {
            Thread.interrupted(); // clear flag so other tests are unaffected
        }
    }

    @Test
    @SuppressWarnings("unchecked")
    public void should_reject_blank_or_oversized_idempotency_key() {
        final var kafkaTemplate = Mockito.mock(KafkaTemplate.class);
        final var producer = new OrdersProducer(kafkaTemplate, "orders");

        Assertions.assertThrows(IllegalArgumentException.class, () -> producer.sendOrder(""));
        Assertions.assertThrows(IllegalArgumentException.class, () -> producer.sendOrder("   "));
        Assertions.assertThrows(IllegalArgumentException.class, () -> producer.sendOrder("x".repeat(513)));
        Assertions.assertThrows(IllegalArgumentException.class, () -> producer.sendOrder(null));
        Mockito.verifyNoInteractions(kafkaTemplate);
    }
}
