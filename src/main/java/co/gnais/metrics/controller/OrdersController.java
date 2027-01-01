package co.gnais.metrics.controller;

import co.gnais.metrics.document.Order;
import co.gnais.metrics.repository.OrderRepository;
import co.gnais.metrics.service.OrdersProducer;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestHeader;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

import java.util.List;
import java.util.stream.StreamSupport;

@RestController
@RequestMapping("/orders")
public class OrdersController {

    private final OrdersProducer ordersProducer;
    private final OrderRepository orderRepository;

    public OrdersController(OrdersProducer ordersProducer, OrderRepository orderRepository) {
        this.ordersProducer = ordersProducer;
        this.orderRepository = orderRepository;
    }

    @GetMapping({"", "/"})
    public List<Order> index() {
        return StreamSupport.stream(orderRepository.findAll().spliterator(), false).toList();
    }

    @PostMapping({"", "/"})
    public ResponseEntity<Order> produce(
            @RequestHeader(value = "Idempotency-Key", required = false) String idempotencyKey) {
        final var order = (idempotencyKey == null || idempotencyKey.isBlank())
                ? ordersProducer.sendOrder()
                : ordersProducer.sendOrder(idempotencyKey);
        return ResponseEntity.status(HttpStatus.ACCEPTED).body(order);
    }
}
