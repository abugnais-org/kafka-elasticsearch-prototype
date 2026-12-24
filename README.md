# Kafka → Elasticsearch prototype

A Spring Boot pipeline that publishes orders to Kafka and indexes them in Elasticsearch:

```
POST /orders/ ──▶ OrdersProducer ──▶ Kafka topic "orders" ──▶ OrdersConsumer ──▶ Elasticsearch index "orders"
GET  /orders/ ◀──────────────────────────────────────────────────────────────────── reads back from Elasticsearch
```

## Run it (Docker Compose)

```shell
./mvnw package
docker compose up --build
```

Then, in another terminal:

```shell
# produce an order (returns 202 with the created order)
curl -X POST http://localhost:8080/orders/

# read orders back from Elasticsearch
curl http://localhost:8080/orders/

# or query Elasticsearch directly
curl http://localhost:9200/orders/_search?pretty
```

Stop with `docker compose down` (add `-v` to also delete the Elasticsearch data volume).
The web app runs only inside Compose — the Kafka advertised listener is the in-network
`kafka:9092` address. For the `orders` topic, the broker auto-creates it on first send.

## Configuration

All settings are in `src/main/resources/application.yml` and can be overridden with
environment variables (defaults shown are for Compose):

| Variable | Default | Purpose |
|---|---|---|
| `KAFKA_BOOTSTRAP_SERVERS` | `kafka:9092` | Kafka bootstrap servers |
| `ES_URIS` | `http://es:9200` | Elasticsearch URIs |
| `ORDERS_TOPIC` | `orders` | Kafka topic / Elasticsearch index name |

## Layout

- `controller/OrdersController` — `POST` produces an order, `GET` lists indexed orders
- `service/OrdersProducer` — creates an `Order` (random UUID + current timestamp) and sends it to Kafka
- `service/OrdersConsumer` — `@KafkaListener` that saves each order to Elasticsearch (creating the index if needed)
- `serializer/` — Jackson JSON (de)serializers for Kafka messages
- `document/Order` + `repository/OrderRepository` — Spring Data Elasticsearch mapping/repository

## Notes on the finished state

This prototype was left unfinished in 2020. In addition to completing the pipeline, the
stack was modernised so it runs today: Spring Boot 3.5 / Java 17 (was 2.3 / Java 11),
Elasticsearch 8 with Spring Data's current client (the `RestHighLevelClient` API it was
written against no longer exists), and KRaft-mode Kafka (no Zookeeper). The manual
Elasticsearch `Config` class was removed — Spring Boot auto-configures the client and
repository scanning from `spring.elasticsearch.uris`. Unit tests cover the producer,
consumer, controller, and serializers; run them with `./mvnw test`.

Known prototype limitations: `GET /orders/` returns every order unpaged, Kafka/ES run
without authentication, and timestamps are epoch-millis `Long`s mapped as ES dates.
