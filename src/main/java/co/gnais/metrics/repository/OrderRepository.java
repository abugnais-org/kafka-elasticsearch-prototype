package co.gnais.metrics.repository;

import co.gnais.metrics.document.Order;
import org.springframework.data.elasticsearch.repository.ElasticsearchRepository;
import java.util.List;

public interface OrderRepository extends ElasticsearchRepository<Order, String> {
    List<Order> findAll();
}
