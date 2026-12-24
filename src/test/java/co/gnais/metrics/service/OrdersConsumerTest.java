package co.gnais.metrics.service;

import co.gnais.metrics.document.Order;
import co.gnais.metrics.repository.OrderRepository;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.mockito.Mockito;
import org.springframework.data.elasticsearch.core.ElasticsearchOperations;
import org.springframework.data.elasticsearch.core.IndexOperations;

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

        consumer.consume(order);

        Mockito.verify(indexOps).create();
        Mockito.verify(repository).save(order);
    }

    @Test
    public void should_not_recreate_existing_index() {
        final var repository = Mockito.mock(OrderRepository.class);
        final var operations = Mockito.mock(ElasticsearchOperations.class);
        final var indexOps = Mockito.mock(IndexOperations.class);
        when(operations.indexOps(Order.class)).thenReturn(indexOps);
        when(indexOps.exists()).thenReturn(true);
        final var consumer = new OrdersConsumer(repository, operations);

        consumer.consume(new Order("id-2", 43L));

        Mockito.verify(indexOps, Mockito.never()).create();
        Mockito.verify(repository).save(Mockito.any(Order.class));
    }

    @Test
    public void should_reject_null_order_without_saving() {
        final var repository = Mockito.mock(OrderRepository.class);
        final var operations = Mockito.mock(ElasticsearchOperations.class);
        final var consumer = new OrdersConsumer(repository, operations);

        Assertions.assertThrows(NullPointerException.class, () -> consumer.consume(null));

        Mockito.verifyNoInteractions(repository, operations);
    }
}
