# Payment Service — Detailed HLD and LLD

**Service:** `payment-service`  
**Port:** `8084`  
**Database:** `payment_db`  
**Status:** Baseline implementation specification for v1

## 1. Purpose and ownership

Owns payment operation per order, amount/currency, payment status, provider reference, mock/provider interaction, and reconciliation state. It never changes Order Service status.

### Dependencies and interactions

Kafka `payment.commands.v1` from Order Service; Kafka `payment.events.v1` back to Order Service; PostgreSQL; mock payment gateway in v1.

### Functional requirements

- Consume `PaymentRequested`.
- Enforce one payment operation per order in v1.
- Use stable idempotency key for all retries/provider calls.
- Persist payment intent and terminal outcome.
- Publish `PaymentSucceeded` or `PaymentFailed` through Outbox.
- Treat timeout as ambiguous until reconciled.
- Expose read-only payment status for operations.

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

Owns payment operation per order, amount/currency, payment status, provider reference, mock/provider interaction, and reconciliation state. It never changes Order Service status.

### Communication design

Payment is initiated only by a Kafka command from the Order Saga. The payment response is a Kafka event, allowing order processing to resume asynchronously. REST is read-only for operational inspection/reconciliation.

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

## 6.4 Payment database (`payment_db`)

### Table: `payments`

One payment per order in v1. The unique order ID and idempotency key prevent duplicate payment creation.

```sql
CREATE TABLE payments (
    id UUID PRIMARY KEY,
    order_id UUID NOT NULL UNIQUE,
    idempotency_key VARCHAR(100) NOT NULL UNIQUE,
    amount NUMERIC(12,2) NOT NULL CHECK (amount >= 0),
    currency CHAR(3) NOT NULL,
    status VARCHAR(30) NOT NULL CHECK (status IN ('INITIATED','PROCESSING','SUCCEEDED','FAILED','REFUND_PENDING','REFUNDED','REQUIRES_RECONCILIATION')),
    provider_reference VARCHAR(100) UNIQUE,
    failure_code VARCHAR(50),
    failure_reason VARCHAR(500),
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    completed_at TIMESTAMPTZ
);
CREATE INDEX idx_payments_status_created ON payments(status, created_at);
```

Payment rules:

- A repeated `PaymentRequested` with the same idempotency key returns/re-publishes the existing outcome; it must not create another charge.
- A timeout from a real provider is an ambiguous result, not a confirmed failure.
- Reconcile using the same provider idempotency key/reference before retrying.
- Store only provider tokens/references and safe metadata; never store card details.
- The mock provider should support deterministic outcomes for tests.

### Transactional Outbox table

This service publishes Kafka events and therefore owns an Outbox table in its own database.

## 6.6 Outbox table (in each producer DB)

Create this table in Order, Inventory, and Payment databases. The Notification Service does not need an Outbox in v1 because it does not publish further events.

```sql
CREATE TABLE outbox_events (
    id UUID PRIMARY KEY,
    aggregate_type VARCHAR(50) NOT NULL,
    aggregate_id UUID NOT NULL,
    event_type VARCHAR(100) NOT NULL,
    topic VARCHAR(150) NOT NULL,
    message_key VARCHAR(100) NOT NULL,
    payload JSONB NOT NULL,
    status VARCHAR(20) NOT NULL DEFAULT 'PENDING' CHECK (status IN ('PENDING','PUBLISHED','FAILED')),
    retry_count INTEGER NOT NULL DEFAULT 0,
    next_attempt_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    published_at TIMESTAMPTZ,
    last_error VARCHAR(500)
);
CREATE INDEX idx_outbox_pending ON outbox_events(status, next_attempt_at, created_at);
```

Outbox publisher behaviour:

1. Claim a bounded batch of due pending rows (multiple publisher instances can use `FOR UPDATE SKIP LOCKED`).
2. Publish to Kafka using `message_key` (normally `orderId`).
3. Wait for broker acknowledgement.
4. Mark the row `PUBLISHED` after acknowledgement.
5. On failure, increment retry count and move `next_attempt_at` using backoff.
6. If the publisher crashes after broker acknowledgement but before marking the row published, it may publish again. Consumers must deduplicate.

Avoid holding a DB transaction open while waiting for a long Kafka call. Use a safe claiming/lease approach or short transactions around claim and status updates. For a single-instance learning version, polling pending rows is sufficient, but keep transactions bounded.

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

## 7.4 Payment Service (port 8084)

| Method | Path | Purpose | Success |
|---|---|---|---|
| GET | `/api/payments/{paymentId}` | Retrieve payment status | 200 |
| GET | `/internal/payments/by-order/{orderId}` | Internal lookup/reconciliation | 200 |
| GET | `/actuator/health` | Health check | 200 |

There is no public payment creation endpoint in v1. Payment is initiated only by consuming `PaymentRequested`.

Mock configuration (development only):

```yaml
app:
  payment:
    mock-outcome: SUCCESS # SUCCESS or FAILURE
```

A later test mode can choose outcome per request so concurrent test orders can exercise both paths.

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

### Event routing for Payment Service

- Consumes `PaymentRequested` from `payment.commands.v1`.
- Publishes `PaymentSucceeded` or `PaymentFailed` to `payment.events.v1`.
- Uses `orderId` as the Kafka record key and preserves `eventId`, `correlationId`, and `causationId`.

## 6. Low-Level Design (LLD)

# 9.4 Payment Service LLD

## Responsibilities

- Consume `PaymentRequested`.
- Deduplicate command/event delivery.
- Enforce one payment operation per order in v1.
- Use a stable idempotency key for mock/provider operation.
- Persist payment outcome.
- Publish `PaymentSucceeded` or `PaymentFailed` using Outbox.
- Expose read-only payment status for operations/reconciliation.

## Suggested packages

```text
com.learning.payment
  PaymentApplication.java
  controller/
    PaymentQueryController.java
  service/
    PaymentCommandHandler.java
    PaymentProcessingService.java
    PaymentReconciliationService.java
  gateway/
    PaymentGateway.java
    MockPaymentGateway.java
    PaymentGatewayResult.java
  repository/
    PaymentRepository.java
    ProcessedEventRepository.java
    OutboxEventRepository.java
  entity/
    PaymentEntity.java
    ProcessedEventEntity.java
    OutboxEventEntity.java
  messaging/
    PaymentCommandConsumer.java
    PaymentOutboxPublisher.java
    event/
  config/
  exception/
```

## Processing algorithm

1. Consume and validate `PaymentRequested`.
2. Begin transaction and check inbox/deduplication.
3. Find payment by order ID/idempotency key. If an existing terminal payment exists, do not invoke the gateway again; ensure the matching result event is available for publication.
4. Create payment record in an appropriate initial/processing state with stable idempotency key.
5. Invoke the gateway using that same idempotency key. For the mock gateway, return deterministic success/failure based on test configuration.
6. Persist result and matching Outbox event, and record command processing. Ensure the implementation accounts for a crash around the provider call.
7. Publish result from Outbox.

For a real external payment provider, do not assume the database transaction can atomically include the provider. Persist an operation intent before the call; use provider idempotency and reconciliation to handle the crash window between external charge and local result persistence.

## Payment acceptance criteria

- Duplicate `PaymentRequested` does not create another payment/charge.
- Payment result includes order ID, payment ID, amount, currency, and status.
- A configured mock failure produces `PaymentFailed`.
- A configured mock success produces `PaymentSucceeded`.
- An ambiguous provider outcome is represented as requiring reconciliation, not fabricated as failure.
- Payment state and result Outbox event are durable.

## 7. Service-specific implementation rules

### Kafka contract
Consumes `PaymentRequested` from `payment.commands.v1`. Publishes `PaymentSucceeded` or `PaymentFailed` to `payment.events.v1`. Result payload includes `orderId`, `paymentId`, `amount`, `currency`, and provider reference or safe failure code/reason. Use `orderId` as Kafka key.

### Payment status model
Suggested statuses: `INITIATED`, `PROCESSING`, `SUCCEEDED`, `FAILED`, `REFUND_PENDING`, `REFUNDED`, `REQUIRES_RECONCILIATION`. V1 uses the mock gateway and one payment operation per order. Multiple attempts/refunds are later extensions.

### Payment processing algorithm
1. Validate `PaymentRequested` and stable idempotency key.
2. Check `processed_events`; if duplicate, do not call gateway again.
3. Look up payment by order ID/idempotency key. If terminal record exists, ensure result event can be re-published from Outbox and return.
4. Persist operation intent/PROCESSING before invoking gateway.
5. Call mock gateway with the same idempotency key; outcome is deterministic/configurable for tests.
6. Persist SUCCEEDED/FAILED and matching result Outbox event.
7. Record command event as processed and commit.
8. Outbox publisher sends the result.

For a real provider, the remote charge and local DB cannot share one ACID transaction. Provider idempotency plus reconciliation is required for crash windows. A timeout is not proof that the charge failed. Never store PAN/CVV.

### REST query API
`GET /api/payments/{paymentId}` returns payment state. `GET /internal/payments/by-order/{orderId}` is an internal read for reconciliation. No public payment creation endpoint is required in v1.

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

PaymentRequested success; configured failure; duplicate command; repeated idempotency key; same order with mismatched amount/currency; crash after payment intent; crash after provider result but before local persistence; ambiguous timeout; event outbox retry; verify only one payment operation/charge per order.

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

- `SERVER_PORT=8084`
- `SPRING_DATASOURCE_URL` for this service's own database only.
- `SPRING_DATASOURCE_USERNAME` / `SPRING_DATASOURCE_PASSWORD` from environment or local secrets.
- `SPRING_FLYWAY_ENABLED=true`
- `MANAGEMENT_ENDPOINTS_WEB_EXPOSURE_INCLUDE=health,info,metrics,prometheus` (expose only what is needed locally).
- `SPRING_KAFKA_BOOTSTRAP_SERVERS` configured for the local broker.
- `MOCK_PAYMENT_OUTCOME=SUCCESS` (switch to `FAILURE` for compensation tests).

## 11. Implementation notes for Codex / developer

Implement only this service. Do not generate or modify the other four services as part of this task. Follow the API, schema, state transitions, and acceptance criteria in this document. Create DTOs, entities, repositories, services, controllers/consumers, Flyway scripts, unit tests, PostgreSQL integration tests, and a README. When a contract is ambiguous, preserve service ownership and at-least-once/idempotent semantics rather than introducing direct cross-database access.
