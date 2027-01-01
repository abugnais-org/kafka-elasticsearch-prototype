package co.gnais.metrics.service;

import co.gnais.metrics.document.Order;
import co.gnais.metrics.repository.OrderRepository;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.mockito.Mockito;
import org.springframework.data.elasticsearch.core.ElasticsearchOperations;
import org.springframework.data.elasticsearch.core.IndexOperations;
import org.springframework.kafka.support.Acknowledgment;

import static org.mockito.Mockito.when;

public class OrdersConsumerTest {

    @Test
    public void should_save_consumed_order_and_create_index_when_missing() {
        final var repository = Mockito.mock(OrderRepository.class);
        final var operations = Mockito.mock(ElasticsearchOperations.class);
        final var indexOps = Mockito.mock(IndexOperations.class);
        when(operations.indexOps(Order.class)).thenReturn(indexOps);
        when(indexOps.exists()).thenReturn(false);
        final var consumer = new OrdersConsumer(repository, operations);
        final var order = new Order("id-1", 42L);
        final var ack = Mockito.mock(Acknowledgment.class);

        consumer.consume(order, ack);

        Mockito.verify(indexOps).create();
        Mockito.verify(repository).save(order);
        Mockito.verify(ack).acknowledge();
    }

    @Test
    public void should_not_recreate_existing_index() {
        final var repository = Mockito.mock(OrderRepository.class);
        final var operations = Mockito.mock(ElasticsearchOperations.class);
        final var indexOps = Mockito.mock(IndexOperations.class);
        when(operations.indexOps(Order.class)).thenReturn(indexOps);
        when(indexOps.exists()).thenReturn(true);
        final var consumer = new OrdersConsumer(repository, operations);
        final var ack = Mockito.mock(Acknowledgment.class);

        consumer.consume(new Order("id-2", 43L), ack);

        Mockito.verify(indexOps, Mockito.never()).create();
        Mockito.verify(repository).save(Mockito.any(Order.class));
        Mockito.verify(ack).acknowledge();
    }

    @Test
    public void should_reject_null_order_without_saving() {
        final var repository = Mockito.mock(OrderRepository.class);
        final var operations = Mockito.mock(ElasticsearchOperations.class);
        final var consumer = new OrdersConsumer(repository, operations);
        final var ack = Mockito.mock(Acknowledgment.class);

        Assertions.assertThrows(RuntimeException.class, () -> consumer.consume(null, ack));

        Mockito.verifyNoInteractions(repository, operations);
    }

    @Test
    public void should_not_acknowledge_when_save_fails() {
        final var repository = Mockito.mock(OrderRepository.class);
        final var operations = Mockito.mock(ElasticsearchOperations.class);
        final var indexOps = Mockito.mock(IndexOperations.class);
        when(operations.indexOps(Order.class)).thenReturn(indexOps);
        when(indexOps.exists()).thenReturn(true);
        final var order = new Order("id-3", 44L);
        Mockito.doThrow(new RuntimeException("ES down")).when(repository).save(order);
        final var consumer = new OrdersConsumer(repository, operations);
        final var ack = Mockito.mock(Acknowledgment.class);

        Assertions.assertThrows(RuntimeException.class, () -> consumer.consume(order, ack));

        Mockito.verify(ack, Mockito.never()).acknowledge();
    }

    @Test
    public void should_treat_already_exists_index_creation_error_as_benign() {
        final var repository = Mockito.mock(OrderRepository.class);
        final var operations = Mockito.mock(ElasticsearchOperations.class);
        final var indexOps = Mockito.mock(IndexOperations.class);
        when(operations.indexOps(Order.class)).thenReturn(indexOps);
        when(indexOps.exists()).thenReturn(false);
        when(indexOps.create()).thenThrow(new RuntimeException("index_already_exists_exception: [orders]"));
        final var consumer = new OrdersConsumer(repository, operations);
        final var order = new Order("id-4", 45L);
        final var ack = Mockito.mock(Acknowledgment.class);

        consumer.consume(order, ack);

        Mockito.verify(repository).save(order);
        Mockito.verify(ack).acknowledge();
    }

    @Test
    public void should_propagate_non_already_exists_index_creation_error() {
        final var repository = Mockito.mock(OrderRepository.class);
        final var operations = Mockito.mock(ElasticsearchOperations.class);
        final var indexOps = Mockito.mock(IndexOperations.class);
        when(operations.indexOps(Order.class)).thenReturn(indexOps);
        when(indexOps.exists()).thenReturn(false);
        when(indexOps.create()).thenThrow(new RuntimeException("cluster unavailable"));
        final var consumer = new OrdersConsumer(repository, operations);
        final var order = new Order("id-5", 46L);
        final var ack = Mockito.mock(Acknowledgment.class);

        Assertions.assertThrows(RuntimeException.class, () -> consumer.consume(order, ack));

        Mockito.verify(repository, Mockito.never()).save(order);
        Mockito.verify(ack, Mockito.never()).acknowledge();
    }
}
