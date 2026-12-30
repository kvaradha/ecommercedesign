# Notification Service — Detailed HLD and LLD

**Service:** `notification-service`  
**Port:** `8085`  
**Database:** `notification_db`  
**Status:** Baseline implementation specification for v1

## 1. Purpose and ownership

Owns notification records, logical notification uniqueness, attempt count, delivery state, and mock email adapter. It is downstream of successful checkout and does not participate in the Saga decision.

### Dependencies and interactions

Consumes `OrderConfirmed` from Kafka `orders.events.v1`; PostgreSQL; mock email gateway/logging in v1. REST is read-only for notification inspection.

### Functional requirements

- Consume `OrderConfirmed`.
- Validate event version, order ID, and recipient.
- Deduplicate exact event ID and logical `(order_id, notification_type)`.
- Persist a notification intent and delivery result/attempt count.
- Simulate email delivery through a mock adapter.
- Expose notifications by order ID.
- Ensure notification failure never changes a confirmed order.

### Non-functional requirements

- Data isolation: only this service accesses its database.
- Reliability: persist state before acknowledging asynchronous messages.
- Idempotency: duplicate requests/commands/events must not repeat business effects.
- Observability: structured logs include `correlationId` and operation name, plus `orderId`, `eventId` and resource ID when available.
- Resilience: bounded timeouts/retries; no unbounded waits or infinite poison-message retries.
- Operability: Actuator health/readiness/liveness and Flyway migrations.

## Project context and shared architecture

This service is one of five independently deployable Spring Boot services in a checkout-only distributed e-commerce system. The services are Product, Inventory, Order, Payment, and Notification.

**Technology baseline:** Java 21, Spring Boot, Maven, PostgreSQL, Kafka (KRaft single-node for local learning), Flyway, Docker, and later Minikube/Kubernetes. Redis is an optional later optimisation, not a correctness dependency.

**System flow:** Client creates an order through Order Service. Order Service obtains a batch product quote over REST, persists an order and Saga, then coordinates inventory reservation and payment over Kafka. After payment succeeds, inventory is committed. Order Service then confirms the order and publishes `OrderConfirmed`; Notification Service records a mock email.

**System boundary rules:**
- Every service owns its own database and writes only to that database.
- Cross-service references such as `product_id` and `order_id` are identifiers, not cross-database foreign keys.
- REST is used for immediate queries/validation; Kafka is used for asynchronous workflow commands and results.
- Kafka is treated as at-least-once. Consumers must be idempotent.
- Use PostgreSQL transactions, unique constraints, and durable state as the source of truth.
- Use `BigDecimal` for money, UUID identifiers, UTC `TIMESTAMPTZ` timestamps, and Flyway migrations.
- Never store card numbers or CVVs in this learning project.

### Logical system architecture

```mermaid
flowchart LR
  Client[Client / Postman] -->|REST| Product[Product Service]
  Client -->|REST| Order[Order Service / Saga Orchestrator]
  Order -->|REST batch quote| Product
  Order -->|Kafka command| Inventory[Inventory Service]
  Inventory -->|Kafka result| Order
  Order -->|Kafka command| Payment[Payment Service]
  Payment -->|Kafka result| Order
  Order -->|OrderConfirmed| Notification[Notification Service]
  Product --> ProductDB[(product_db)]
  Inventory --> InventoryDB[(inventory_db)]
  Order --> OrderDB[(order_db)]
  Payment --> PaymentDB[(payment_db)]
  Notification --> NotificationDB[(notification_db)]
  Kafka[(Kafka)]
  Order <--> Kafka
  Inventory <--> Kafka
  Payment <--> Kafka
  Notification --> Kafka
```

### Shared runtime conventions

- Local service ports: Product `8081`, Inventory `8082`, Order `8083`, Payment `8084`, Notification `8085`.
- Standard headers: `X-Correlation-Id` for tracing; `Idempotency-Key` for order creation.
- JSON APIs use camelCase field names. Return DTOs, never JPA entities.
- Use Actuator health, liveness, and readiness endpoints. Keep internal/admin APIs protected when moving beyond local development.
- Use Flyway for schema migrations. Do not use Hibernate `ddl-auto=update` as the schema-management strategy.
- Configure bounded connection/read timeouts, retry only transient failures, and use bounded exponential backoff with jitter.

### Correlation ID propagation

- At HTTP entry, reuse a valid UUID from `X-Correlation-Id` or generate one if absent or malformed. Echo it in every response header and in the error body as `correlationId`. Forward it on downstream calls and retries, including the Product batch quote.
- Order copies the checkout ID into the first reservation command. Consumers preserve the incoming `correlationId` on all resulting events, including failures and compensation. Keep `orderId` as the checkout Kafka key. Each new message gets its own `eventId` and references its triggering message via `causationId` when applicable.
- Persist the complete envelope in the outbox. Publishers and retries reuse the stored IDs. Order saves the checkout correlation ID in initial Saga history for recovery. A later status request has its own HTTP context.
- Set `correlationId` in the logging MDC at HTTP entry, Kafka consumption and outbox dispatch. Propagate context across worker threads and restore previous context in a finally block, including on errors.
- Verify a checkout with distinct correlation and order IDs across Product, Order, Inventory, Payment and Notification logs. Test generated IDs, retries, compensation and consecutive requests on a reused thread for context leakage.

### Standard error response

```json
{
  "timestamp": "2026-12-23T14:00:00Z",
  "status": 409,
  "code": "BUSINESS_CONFLICT",
  "message": "The request conflicts with the current resource state",
  "correlationId": "correlation-uuid",
  "details": []
}
```

### Shared Kafka event envelope

```json
{
  "eventId": "event-uuid",
  "eventType": "SomeEvent",
  "eventVersion": 1,
  "occurredAt": "2026-12-23T14:00:01Z",
  "correlationId": "correlation-uuid",
  "causationId": "previous-event-or-command-uuid",
  "aggregateType": "Order",
  "aggregateId": "order-uuid",
  "payload": {}
}
```

Use a stable event schema; do not make Java package/class names the wire contract. Use `orderId` as Kafka key for order-related messages. Ordering is guaranteed only within a topic partition, not across topics.


## 2. Service-level HLD

### Responsibility boundary

Owns notification records, logical notification uniqueness, attempt count, delivery state, and mock email adapter. It is downstream of successful checkout and does not participate in the Saga decision.

### Communication design

Notification is asynchronous and is triggered by `OrderConfirmed`. It must not be called synchronously from checkout because notification delivery is a downstream side effect and must not delay order confirmation.

### Placement in checkout flow

```mermaid
flowchart LR
  Order[Order Service / Saga] -->|quote REST| Product[Product Service]
  Order -->|Kafka command| Inventory[Inventory Service]
  Inventory -->|Kafka result| Order
  Order -->|Kafka command| Payment[Payment Service]
  Payment -->|Kafka result| Order
  Order -->|OrderConfirmed| Notification[Notification Service]
```

The arrows shown are system-level relationships; only the interactions listed under this service's dependencies apply to this service.

## 3. Database design and DDL

## 6.5 Notification database (`notification_db`)

```sql
CREATE TABLE notifications (
    id UUID PRIMARY KEY,
    order_id UUID NOT NULL,
    event_id UUID NOT NULL UNIQUE,
    notification_type VARCHAR(40) NOT NULL,
    recipient VARCHAR(320) NOT NULL,
    status VARCHAR(20) NOT NULL CHECK (status IN ('PENDING','SENT','FAILED')),
    payload JSONB,
    attempt_count INTEGER NOT NULL DEFAULT 0,
    last_error VARCHAR(500),
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    sent_at TIMESTAMPTZ,
    CONSTRAINT uk_order_notification UNIQUE(order_id, notification_type)
);
CREATE INDEX idx_notifications_status_created ON notifications(status, created_at);
```

The unique `event_id` deduplicates an exact event. The `(order_id, notification_type)` constraint prevents duplicate logical confirmation notifications if an upstream producer accidentally emits a second event with a different event ID.

### Inbox / processed-event table

This service consumes Kafka events and therefore owns an inbox/deduplication table in its own database.

## 6.7 Inbox / processed-event table (in each consumer DB)

Create in Inventory, Order, Payment, and Notification databases where Kafka consumers process events.

```sql
CREATE TABLE processed_events (
    event_id UUID PRIMARY KEY,
    event_type VARCHAR(100) NOT NULL,
    processed_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);
```

The consumer's local business update, `processed_events` insertion, and any resulting Outbox event must commit in the same local database transaction. If the event is already present, skip its business effect. Commit the Kafka offset only after the local transaction succeeds.

For commands where a durable rejection result must be published (e.g. insufficient stock), persist the deduplication record and rejection result Outbox row together. Do not roll back the only record of the failure and then acknowledge the message.

---

## 4. REST API specification

## 7.5 Notification Service (port 8085)

| Method | Path | Purpose | Success |
|---|---|---|---|
| GET | `/api/notifications?orderId={orderId}` | Inspect notification records | 200 |
| GET | `/actuator/health` | Health check | 200 |

The main integration is a Kafka consumer of `OrderConfirmed`. The service stores the notification record and mock delivery result. It must not block order confirmation.

---

## 5. Kafka integration and event contracts

## 8.1 Topic plan

| Topic | Producer | Consumer | Commands/events |
|---|---|---|---|
| `inventory.commands.v1` | Order | Inventory | Reserve, release, commit |
| `inventory.events.v1` | Inventory | Order | Reserved, reservation failed, released, committed |
| `payment.commands.v1` | Order | Payment | Payment requested (refund commands later) |
| `payment.events.v1` | Payment | Order | Payment succeeded/failed (refund results later) |
| `orders.events.v1` | Order | Notification | Order confirmed |

For the first local implementation, use one partition per topic. Later test multiple partitions and consumer instances. Set Kafka record key to `orderId` to preserve per-order ordering within a topic. Ordering is only guaranteed within a partition, not across different topics.

Consumer groups:

- `inventory-service-v1`
- `order-service-inventory-events-v1`
- `payment-service-v1`
- `order-service-payment-events-v1`
- `notification-service-v1`

## 8.3 Command/event types

### Inventory commands

- `InventoryReservationRequested`
- `InventoryReleaseRequested`
- `InventoryCommitRequested`

### Inventory events

- `InventoryReserved`
- `InventoryReservationFailed`
- `InventoryReleased`
- `InventoryCommitted`
- `InventoryOperationFailed` (optional generic technical outcome; define exact retry semantics before use)

### Payment command

- `PaymentRequested`

Later:

- `RefundRequested`

### Payment events

- `PaymentSucceeded`
- `PaymentFailed`

Later:

- `RefundSucceeded`
- `RefundFailed`

### Order event

- `OrderConfirmed`

### Event routing for Notification Service

- Consumes `OrderConfirmed` from `orders.events.v1` in consumer group `notification-service-v1`.
- Does not publish Kafka events in v1; therefore, it does not need an Outbox table.
- Uses `eventId` and `(orderId, notificationType)` for exact and logical deduplication.

## 6. Low-Level Design (LLD)

# 9.5 Notification Service LLD

## Responsibilities

- Consume `OrderConfirmed`.
- Validate the event and recipient.
- Deduplicate exact event IDs and logical notification `(order_id, notification_type)`.
- Record notification status/attempt count.
- Simulate delivery by logging a message or calling a local mock adapter.
- Expose notification records for inspection.

## Suggested packages

```text
com.learning.notification
  NotificationApplication.java
  controller/
    NotificationQueryController.java
  service/
    NotificationEventHandler.java
    NotificationDeliveryService.java
  gateway/
    NotificationGateway.java
    MockEmailGateway.java
  repository/
    NotificationRepository.java
    ProcessedEventRepository.java
  entity/
    NotificationEntity.java
    ProcessedEventEntity.java
  messaging/
    OrderEventConsumer.java
    event/
  config/
  exception/
```

## Processing algorithm

1. Consume `OrderConfirmed`.
2. Begin local transaction.
3. Check `processed_events` and existing `(order_id, notification_type)`.
4. Insert notification row as PENDING and record event processing safely.
5. Invoke mock delivery using a deterministic notification idempotency key; update to SENT or FAILED and increment attempt count.
6. Commit state. If using an external email provider later, use a durable delivery intent/outbox-like pattern and provider deduplication where available.

For v1, a simple mock gateway can log:

```text
MOCK EMAIL: order ORD-2026-000001 confirmed; recipient customer@example.com
```

Notification failure must not roll back or change a confirmed order. Add retry policy for notification delivery independently.

## Notification acceptance criteria

- One logical order-confirmation notification is recorded per order/type.
- Duplicate Kafka event does not create a second logical notification.
- Failure is recorded and can be retried independently.
- Notification processing does not block checkout confirmation.

---

## 7. Service-specific implementation rules

### Kafka contract
Consumes `OrderConfirmed` from `orders.events.v1` using consumer group `notification-service-v1`. The event contains `orderId`, `orderNumber`, `customerEmail`, `amount`, and `currency`. There is no need to publish an event from Notification Service in v1.

### Processing algorithm
1. Validate event envelope and payload.
2. Begin local transaction and check `processed_events`.
3. Check existing `(order_id, notification_type)` to prevent a second logical confirmation even if producer emitted a different event ID.
4. Create notification intent as `PENDING` and record event deduplication.
5. Invoke `MockEmailGateway` with deterministic notification key; record `SENT` or `FAILED`, attempt count, and safe error.
6. Commit durable state. For a real external email provider, persist delivery intent before the external call and use provider idempotency where available.

### Delivery semantics
Order confirmation is not rolled back when notification delivery fails. Retry notification independently. V1 logs a mock line such as `MOCK EMAIL: order ORD-... confirmed; recipient ...`. No Outbox is required because Notification Service does not publish downstream Kafka events in this version.

## 8. Resilience and operational behaviour

Apply the shared principles below only to this service's dependencies and operations:

# 10. Resilience and operational behaviour

## 10.1 REST resilience

For Order → Product quote:

- Set connection and response/read timeouts.
- Retry only safe transient errors (connection reset, selected 5xx) with a small attempt limit and jitter.
- Do not retry validation errors or 4xx business responses.
- Use a circuit breaker to fail fast if Product Service remains unhealthy.
- Do not hold a DB transaction open during the REST call.

The quote call occurs before order persistence in v1. This avoids creating an order with incomplete price information. The client may retry the create request using the same idempotency key.

## 10.2 Kafka resilience

- Outbox is durable source for messages waiting to publish.
- Consumer DB transaction must complete before offset commit.
- Duplicate events are normal and expected.
- Retry transient errors with bounded backoff.
- Route poison messages to a DLT and alert.
- Monitor consumer lag and oldest pending Outbox age.

## 10.3 Idempotency matrix

| Operation | Idempotency control |
|---|---|
| Create order | `(customer_id, idempotency_key)` plus request hash |
| Reserve inventory | Unique reservation per `order_id`, command event ID, guarded reservation state |
| Release inventory | Reservation row lock/state transition; repeated release is no-op success |
| Commit inventory | Reservation row lock/state transition; repeated commit is no-op success |
| Process payment | Unique order/payment idempotency key; provider idempotency |
| Consume Kafka event | `processed_events.event_id` unique key |
| Send notification | Event ID unique and `(order_id, notification_type)` unique |
| Publish Outbox | At-least-once publication; consumer deduplication |

## 10.4 Important failure scenarios to test

| Scenario | Expected result | Concepts demonstrated |
|---|---|---|
| Two orders compete for last unit | Exactly one reservation succeeds | Atomic conditional update, transaction isolation |
| Inventory command delivered twice | One stock reservation | Inbox + business uniqueness |
| Order DB commits but Kafka is unavailable | Outbox remains pending; publish later | Transactional Outbox |
| Publisher crashes after Kafka ack | Event may be duplicated; consumer safely deduplicates | At-least-once delivery |
| Payment fails after reservation | Inventory release; order failed after release | Saga compensation |
| Payment succeeds but Order Service is down | Result remains in Kafka/Outbox and is processed later | Durable messaging, recovery |
| Payment times out after provider accepted it | Reconcile same payment key; do not charge again | Ambiguous outcome handling |
| Inventory commit transiently fails | Retry idempotent commit; do not confirm early | Retry and state machine |
| Notification consumer crashes | Event redelivered; one logical notification | Idempotent consumer |
| Product Service unavailable during quote | Reject/defer request without partial order | Timeout, circuit breaker |
| Kafka consumer receives poison schema | Bounded retries, DLT, alert | Dead-letter handling |
| Service pod is killed during Saga | Workflow resumes from durable state | Kubernetes recovery, Outbox/Inbox |

---

## 9. Test plan and acceptance criteria

### Required test scenarios

Consume a valid OrderConfirmed; invalid/missing recipient; duplicate same event ID; different event ID for same order/type; transient mock-delivery failure and retry; consumer crash/redelivery; verify one logical notification; verify notification failure does not mutate order status.

### Definition of done

- Flyway migrations create the service schema from an empty database.
- All REST contracts or Kafka contracts described above are implemented and validated.
- No other service accesses this service's database.
- Duplicate operations are safe and do not repeat business effects.
- Failure cases are tested, not only the happy path.
- Unit tests and PostgreSQL integration tests pass.
- README explains configuration, startup, health endpoint, and test commands.

## 10. Runtime and configuration checklist

Use environment-specific configuration; do not hardcode credentials.

- `SERVER_PORT=8085`
- `SPRING_DATASOURCE_URL` for this service's own database only.
- `SPRING_DATASOURCE_USERNAME` / `SPRING_DATASOURCE_PASSWORD` from environment or local secrets.
- `SPRING_FLYWAY_ENABLED=true`
- `MANAGEMENT_ENDPOINTS_WEB_EXPOSURE_INCLUDE=health,info,metrics,prometheus` (expose only what is needed locally).
- `SPRING_KAFKA_BOOTSTRAP_SERVERS` configured for the local broker.

## 11. Implementation notes for Codex / developer

Implement only this service. Do not generate or modify the other four services as part of this task. Follow the API, schema, state transitions, and acceptance criteria in this document. Create DTOs, entities, repositories, services, controllers/consumers, Flyway scripts, unit tests, PostgreSQL integration tests, and a README. When a contract is ambiguous, preserve service ownership and at-least-once/idempotent semantics rather than introducing direct cross-database access.
