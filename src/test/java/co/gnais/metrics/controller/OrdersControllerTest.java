package co.gnais.metrics.controller;

import co.gnais.metrics.document.Order;
import co.gnais.metrics.repository.OrderRepository;
import co.gnais.metrics.service.OrdersProducer;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.Mockito;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.setup.MockMvcBuilders;

import java.util.List;

import static org.mockito.Mockito.when;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

public class OrdersControllerTest {

    private final OrdersProducer producer = Mockito.mock(OrdersProducer.class);
    private final OrderRepository repository = Mockito.mock(OrderRepository.class);
    private MockMvc mockMvc;

    @BeforeEach
    void setUp() {
        mockMvc = MockMvcBuilders.standaloneSetup(new OrdersController(producer, repository)).build();
    }

    @Test
    public void get_orders_returns_orders_from_repository() throws Exception {
        when(repository.findAll()).thenReturn(List.of(new Order("id-1", 123L)));

        mockMvc.perform(get("/orders/"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$[0].id").value("id-1"))
                .andExpect(jsonPath("$[0].timestamp").value(123));
    }

    @Test
    public void post_orders_produces_an_order_and_returns_it_as_accepted() throws Exception {
        when(producer.sendOrder()).thenReturn(new Order("id-2", 456L));

        mockMvc.perform(post("/orders/"))
                .andExpect(status().isAccepted())
                .andExpect(jsonPath("$.id").value("id-2"))
                .andExpect(jsonPath("$.timestamp").value(456));

        Mockito.verify(producer).sendOrder();
        Assertions.assertNotNull(producer);
    }

    @Test
    public void post_orders_uses_namespaced_hash_of_idempotency_key_as_order_id() throws Exception {
        String expectedId = OrdersController.namespacedOrderId("client-key-1");
        when(producer.sendOrder(expectedId)).thenReturn(new Order(expectedId, 789L));

        mockMvc.perform(post("/orders/").header("Idempotency-Key", "client-key-1"))
                .andExpect(status().isAccepted())
                .andExpect(jsonPath("$.id").value(expectedId));

        Mockito.verify(producer).sendOrder(expectedId);
    }

    @Test
    public void namespaced_order_id_is_deterministic_and_namespaced() {
        String a = OrdersController.namespacedOrderId("key-a");
        String b = OrdersController.namespacedOrderId("key-a");
        String c = OrdersController.namespacedOrderId("key-b");
        Assertions.assertEquals(a, b);
        Assertions.assertNotEquals(a, c);
        Assertions.assertTrue(a.startsWith("idem-"));
    }

    @Test
    public void post_orders_rejects_oversized_idempotency_key() throws Exception {
        String tooLong = "x".repeat(513);

        mockMvc.perform(post("/orders/").header("Idempotency-Key", tooLong))
                .andExpect(status().isBadRequest());

        Mockito.verify(producer, Mockito.never()).sendOrder(Mockito.anyString());
        Mockito.verify(producer, Mockito.never()).sendOrder();
    }
}
