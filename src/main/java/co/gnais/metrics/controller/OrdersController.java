package co.gnais.metrics.controller;

import co.gnais.metrics.document.Order;
import co.gnais.metrics.repository.OrderRepository;
import co.gnais.metrics.service.OrdersProducer;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;
import java.util.List;
import java.util.concurrent.ExecutionException;

@RestController
@RequestMapping("/orders")
public class OrdersController {
    @Autowired
    private OrdersProducer ordersProducer;

    @Autowired
    private OrderRepository orderRepository;

    @GetMapping("/")
    public List<Order> index() {
        return orderRepository.findAll();
    }

    @PostMapping("/")
    public String produce() throws ExecutionException, InterruptedException {
        ordersProducer.sendMessage("hello world!\n");
        return "done";
    }
}
