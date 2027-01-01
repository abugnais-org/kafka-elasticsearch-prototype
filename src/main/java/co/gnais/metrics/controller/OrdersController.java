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

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.HexFormat;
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

    private static final int MAX_IDEMPOTENCY_KEY_BYTES = 512;

    @PostMapping({"", "/"})
    public ResponseEntity<Order> produce(
            @RequestHeader(value = "Idempotency-Key", required = false) String idempotencyKey) {
        if (idempotencyKey != null && idempotencyKey.getBytes(StandardCharsets.UTF_8).length
                > MAX_IDEMPOTENCY_KEY_BYTES) {
            // Elasticsearch rejects document _id values longer than 512 bytes.
            return ResponseEntity.badRequest().build();
        }
        final var order = (idempotencyKey == null || idempotencyKey.isBlank())
                ? ordersProducer.sendOrder()
                : ordersProducer.sendOrder(namespacedOrderId(idempotencyKey));
        return ResponseEntity.status(HttpStatus.ACCEPTED).body(order);
    }

    /**
     * Derive a namespaced, fixed-size document id from a client Idempotency-Key.
     * Namespacing prevents a caller from overwriting/pre-creating an arbitrary
     * existing order document by guessing its id, while keeping retries with the
     * same key idempotent.
     */
    static String namespacedOrderId(String idempotencyKey) {
        try {
            byte[] hash = MessageDigest.getInstance("SHA-256")
                    .digest(idempotencyKey.getBytes(StandardCharsets.UTF_8));
            return "idem-" + HexFormat.of().formatHex(hash);
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException("SHA-256 not available", e);
        }
    }
}
