# Order Service — Detailed HLD and LLD

**Service:** `order-service`  
**Port:** `8083`  
**Database:** `order_db`  
**Status:** Baseline implementation specification for v1

## 1. Purpose and ownership

Owns order headers and immutable item snapshots, customer checkout details, order status, Saga state/history, idempotency keys, and orchestration decisions. It coordinates other services but never writes their databases.

### Dependencies and interactions

Client REST; Product Service batch quote REST; Kafka inventory command/results; Kafka payment command/results; Kafka order-confirmed event to Notification Service; PostgreSQL; Kafka broker.

### Functional requirements

- Accept checkout and immediately return an order identifier.
- Enforce customer-scoped idempotency key and request-body hash.
- Obtain and snapshot product quote before order persistence.
- Start and persist Saga orchestration.
- Process inventory/payment outcomes and publish next commands.
- Confirm only after payment success and inventory commit.
- Compensate payment failure by requesting inventory release.
- Expose order status and Saga timeline.
- Reconcile stale or ambiguous Saga states.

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

Owns order headers and immutable item snapshots, customer checkout details, order status, Saga state/history, idempotency keys, and orchestration decisions. It coordinates other services but never writes their databases.

### Communication design

Create order is REST and returns 202 after durable local acceptance. Product quote is synchronous REST before order creation. Inventory/payment coordination and confirmation notification are asynchronous Kafka workflows. The Saga orchestrator is Order Service.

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

## 6.3 Order database (`order_db`)

### Table: `orders`

| Column | Type | Rules | Purpose |
|---|---|---|---|
| `id` | UUID | PK | Order ID |
| `order_number` | VARCHAR(40) | NOT NULL, UNIQUE | Human-readable order number |
| `customer_id` | UUID | NOT NULL | Customer identifier (not authenticated in v1) |
| `customer_email` | VARCHAR(320) | NOT NULL | Notification recipient snapshot |
| `status` | VARCHAR(30) | NOT NULL | Public order state |
| `currency` | CHAR(3) | NOT NULL | Currency |
| `subtotal` | NUMERIC(12,2) | NOT NULL, >= 0 | Items subtotal |
| `total_amount` | NUMERIC(12,2) | NOT NULL, >= 0 | Total in v1 equals subtotal |
| `failure_code` | VARCHAR(50) | nullable | Failure code |
| `failure_reason` | VARCHAR(500) | nullable | Safe failure reason |
| `idempotency_key` | VARCHAR(100) | NOT NULL | Client retry key |
| `request_hash` | VARCHAR(64) | NOT NULL | Normalized request hash |
| `version` | BIGINT | NOT NULL | Optimistic locking |
| `created_at` | TIMESTAMPTZ | NOT NULL | Creation time |
| `updated_at` | TIMESTAMPTZ | NOT NULL | Update time |

Unique `(customer_id, idempotency_key)`.

### Table: `order_items`

Stores the quote snapshot. Do not join to Product DB to reconstruct historical order prices.

| Column | Type | Rules | Purpose |
|---|---|---|---|
| `id` | UUID | PK | Item row ID |
| `order_id` | UUID | FK to orders | Parent order |
| `product_id` | UUID | NOT NULL | External product ID |
| `sku` | VARCHAR(64) | NOT NULL | SKU snapshot |
| `product_name` | VARCHAR(200) | NOT NULL | Name snapshot |
| `product_version` | BIGINT | NOT NULL | Product version at quote |
| `unit_price` | NUMERIC(12,2) | NOT NULL, >= 0 | Price snapshot |
| `quantity` | INTEGER | NOT NULL, > 0 | Quantity |
| `line_total` | NUMERIC(12,2) | NOT NULL, >= 0 | Calculated line total |

Unique `(order_id, product_id)`.

### Table: `saga_instances`

| Column | Type | Rules | Purpose |
|---|---|---|---|
| `id` | UUID | PK | Saga ID |
| `order_id` | UUID | FK to orders, UNIQUE | One Saga per order |
| `current_step` | VARCHAR(40) | NOT NULL | Current workflow step |
| `status` | VARCHAR(30) | NOT NULL | RUNNING/COMPENSATING/COMPLETED/FAILED/REQUIRES_ATTENTION |
| `retry_count` | INTEGER | NOT NULL, default 0 | Retry tracking |
| `last_error` | VARCHAR(500) | nullable | Last safe error |
| `version` | BIGINT | NOT NULL, default 0 | Optimistic locking |
| `started_at` | TIMESTAMPTZ | NOT NULL | Start time |
| `updated_at` | TIMESTAMPTZ | NOT NULL | Last update |
| `completed_at` | TIMESTAMPTZ | nullable | Completion time |

### Table: `saga_step_history`

Append-only record of each transition/event for debugging and interview demonstrations.

```sql
CREATE TABLE orders (
    id UUID PRIMARY KEY,
    order_number VARCHAR(40) NOT NULL UNIQUE,
    customer_id UUID NOT NULL,
    customer_email VARCHAR(320) NOT NULL,
    status VARCHAR(30) NOT NULL CHECK (status IN ('PENDING','CONFIRMED','REJECTED','COMPENSATING','FAILED','CANCELLED','REQUIRES_ATTENTION')),
    currency CHAR(3) NOT NULL,
    subtotal NUMERIC(12,2) NOT NULL CHECK (subtotal >= 0),
    total_amount NUMERIC(12,2) NOT NULL CHECK (total_amount >= 0),
    failure_code VARCHAR(50),
    failure_reason VARCHAR(500),
    idempotency_key VARCHAR(100) NOT NULL,
    request_hash VARCHAR(64) NOT NULL,
    version BIGINT NOT NULL DEFAULT 0,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    CONSTRAINT uk_customer_idempotency UNIQUE(customer_id, idempotency_key)
);

CREATE TABLE order_items (
    id UUID PRIMARY KEY,
    order_id UUID NOT NULL REFERENCES orders(id),
    product_id UUID NOT NULL,
    sku VARCHAR(64) NOT NULL,
    product_name VARCHAR(200) NOT NULL,
    product_version BIGINT NOT NULL,
    unit_price NUMERIC(12,2) NOT NULL CHECK (unit_price >= 0),
    quantity INTEGER NOT NULL CHECK (quantity > 0),
    line_total NUMERIC(12,2) NOT NULL CHECK (line_total >= 0),
    CONSTRAINT uk_order_product UNIQUE(order_id, product_id)
);

CREATE TABLE saga_instances (
    id UUID PRIMARY KEY,
    order_id UUID NOT NULL UNIQUE REFERENCES orders(id),
    current_step VARCHAR(40) NOT NULL,
    status VARCHAR(30) NOT NULL CHECK (status IN ('RUNNING','COMPENSATING','COMPLETED','FAILED','REQUIRES_ATTENTION')),
    retry_count INTEGER NOT NULL DEFAULT 0,
    last_error VARCHAR(500),
    version BIGINT NOT NULL DEFAULT 0,
    started_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    completed_at TIMESTAMPTZ
);

CREATE TABLE saga_step_history (
    id UUID PRIMARY KEY,
    saga_id UUID NOT NULL REFERENCES saga_instances(id),
    step_name VARCHAR(40) NOT NULL,
    outcome VARCHAR(30) NOT NULL,
    event_id UUID,
    details JSONB,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);
CREATE INDEX idx_orders_customer_created ON orders(customer_id, created_at DESC);
CREATE INDEX idx_orders_status_created ON orders(status, created_at);
CREATE INDEX idx_saga_status_updated ON saga_instances(status, updated_at);
CREATE INDEX idx_saga_history_saga_time ON saga_step_history(saga_id, created_at);
```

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

## 7.3 Order Service (port 8083)

| Method | Path | Purpose | Success |
|---|---|---|---|
| POST | `/api/orders` | Accept/start an order | 202 |
| GET | `/api/orders/{orderId}` | Retrieve order status/details | 200 |
| GET | `/api/orders` | List orders for customer (filter/pagination) | 200 |
| GET | `/api/orders/{orderId}/timeline` | Retrieve Saga transitions | 200 |
| POST | `/api/orders/{orderId}/cancel` | Cancellation (later phase) | 202 |
| GET | `/actuator/health` | Health check | 200 |

### Create order request

Headers:

```http
Idempotency-Key: customer-123-checkout-001
X-Correlation-Id: optional-correlation-uuid
Content-Type: application/json
```

Body:

```json
{
  "customerId": "customer-uuid",
  "customerEmail": "customer@example.com",
  "items": [
    { "productId": "product-uuid-1", "quantity": 2 }
  ]
}
```

Response:

```json
{
  "orderId": "order-uuid",
  "orderNumber": "ORD-2026-000001",
  "status": "PENDING",
  "currency": "INR",
  "totalAmount": 100000.00,
  "message": "Order accepted for processing"
}
```

Use `202 Accepted`; the order is accepted but checkout is not complete. The response must not claim payment or reservation has succeeded.

### Get order response

Include order ID/number, customer ID, status, currency, total, item snapshots, safe failure code/reason if relevant, created/updated timestamps. Do not return internal secrets or provider response payloads.

### Idempotency behaviour

- Require `Idempotency-Key` for `POST /api/orders`.
- Scope the key by customer ID: unique `(customer_id, idempotency_key)`.
- Compute a stable hash of the normalized request body.
- Same key + same request hash: return the existing order and status.
- Same key + different hash: return `409 Conflict`.
- Persist idempotency result in the same transaction as order creation.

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

### Event routing for Order Service

- Publishes inventory reservation/release/commit commands to `inventory.commands.v1`.
- Consumes inventory outcomes from `inventory.events.v1`.
- Publishes `PaymentRequested` to `payment.commands.v1` and consumes payment outcomes from `payment.events.v1`.
- Publishes `OrderConfirmed` to `orders.events.v1`.
- Uses `orderId` as Kafka record key for all order-related commands/events.

## 6. Low-Level Design (LLD)

# 9.3 Order Service LLD

## Responsibilities

- Validate incoming checkout request.
- Enforce client idempotency.
- Obtain current product quote.
- Save order and immutable price/name snapshots.
- Start and persist Saga.
- Process Inventory and Payment result events.
- Publish subsequent commands transactionally via Outbox.
- Expose status and Saga timeline.
- Reconcile stale Saga instances.

## Suggested packages

```text
com.learning.order
  OrderApplication.java
  controller/
    OrderController.java
    OrderTimelineController.java
  service/
    OrderApplicationService.java
    OrderQueryService.java
    OrderIdempotencyService.java
    OrderSagaOrchestrator.java
    SagaReconciliationService.java
  client/
    ProductServiceClient.java
  repository/
    OrderRepository.java
    OrderItemRepository.java
    SagaInstanceRepository.java
    SagaStepHistoryRepository.java
    ProcessedEventRepository.java
    OutboxEventRepository.java
  entity/
    OrderEntity.java
    OrderItemEntity.java
    SagaInstanceEntity.java
    SagaStepHistoryEntity.java
    ProcessedEventEntity.java
    OutboxEventEntity.java
  messaging/
    InventoryEventConsumer.java
    PaymentEventConsumer.java
    OrderEventPublisher.java
    OrderOutboxPublisher.java
    event/
  saga/
    OrderSagaState.java
    SagaStep.java
    SagaTransitionHandler.java
  dto/
  mapper/
  config/
  exception/
```

## Create-order algorithm

1. Validate `Idempotency-Key`, customer ID, email format, non-empty items, and positive quantities.
2. Validate each quantity as a positive integer. Consolidate duplicate product IDs with overflow checks and calculate a stable request hash from normalized input (excluding volatile timestamps/headers).
3. Look up `(customer_id, idempotency_key)`:
   - Existing same hash: return existing order.
   - Existing different hash: return `409 Conflict`.
4. Send only distinct product IDs in `productIds` to the Product batch quote endpoint with explicit connection/read timeout and bounded retry for safe transient errors.
5. Match by ID and require each requested ID exactly once, no extras and one currency. Using BigDecimal, multiply each unit price by the consolidated requested quantity and sum line totals. Store currency on the order and send the same quantities to Inventory for reservation.
6. Recalculate totals with Java `BigDecimal` and verify response consistency; do not trust client-supplied prices (the client does not send prices).
7. In one local DB transaction insert order `PENDING`, order-item snapshots, Saga `RESERVING_INVENTORY`, initial Saga history, and Outbox `InventoryReservationRequested`.
8. Commit, then return `202 Accepted` with the order ID.

If Product Service is unavailable before the order is created, fail the request cleanly (e.g. `503`) rather than creating an order without a valid quote. If the quote call succeeds but the order DB transaction fails, no inventory command has been published.

## Event handling algorithm

Each Inventory/Payment event consumer:

1. Validate envelope, event version, IDs, and payload.
2. Begin local database transaction.
3. Check `processed_events`; if duplicate, no-op (and ensure offset can be committed safely).
4. Load Saga and order with a lock or optimistic version.
5. Verify event is valid for the current Saga step. A stale/duplicate/out-of-order event must not regress state.
6. Apply order/Saga transition and append `saga_step_history`.
7. Insert next command/event into Outbox in the same transaction, if applicable.
8. Insert `processed_events` row.
9. Commit DB transaction.
10. Only then allow Kafka offset acknowledgement/commit.

Handle concurrent events for the same order with optimistic locking or a row-level lock. The event handler must be safe if two service instances receive/retry the same event.

## Order status endpoint

`GET /api/orders/{orderId}` should return the customer-visible order status and item snapshots. It should not synchronously call Inventory or Payment to reconstruct status; the Order Service's own Saga state is the read model for checkout.

## Timeline endpoint

`GET /api/orders/{orderId}/timeline` returns ordered Saga history with timestamps, step names, outcomes, correlation IDs/event IDs as appropriate, and safe details. Never expose internal stack traces or secrets.

## Reconciliation job

- Periodically find Saga instances in `RUNNING`/`COMPENSATING` beyond a configurable age.
- Inspect current step and retry policy.
- Query Payment Service by order ID only for ambiguous payment states; do not blindly issue a new payment.
- Re-publish pending Outbox rows through normal Outbox logic.
- Re-drive safe idempotent commands if the Saga policy permits.
- Move exhausted or ambiguous cases to `REQUIRES_ATTENTION` and emit an operational alert/metric.
- Make the job safe to run on multiple replicas (DB claim/locking or leader/scheduler coordination).

## Order Service acceptance criteria

- Same idempotency key and same body returns the same order.
- Same key with a different body returns conflict.
- Order item price/name remain unchanged if Product Service data changes later.
- Order starts as PENDING and is not confirmed on command publication alone.
- Only a valid `InventoryCommitted` after `PaymentSucceeded` confirms the order.
- Inventory failure rejects without payment.
- Payment failure triggers inventory release and marks FAILED only after release succeeds.
- Duplicate/out-of-order events do not repeat transitions or regress state.
- Timeline records each valid transition.
- Outbox reliably carries commands/events after process restart.

## 7. Service-specific implementation rules

### Saga state machine
The customer-facing order status is deliberately simpler than the internal Saga step. Suggested order states: `PENDING`, `CONFIRMED`, `REJECTED`, `COMPENSATING`, `FAILED`, `CANCELLED`. Saga statuses: `RUNNING`, `COMPENSATING`, `COMPLETED`, `FAILED`. Steps include `RESERVING_INVENTORY`, `PROCESSING_PAYMENT`, `COMMITTING_INVENTORY`, and `RELEASING_INVENTORY`.

### Happy path
1. Validate request and idempotency key.
2. Call Product batch quote, validate returned products/currency, compute totals using BigDecimal.
3. In one local transaction persist order, order-item snapshots, Saga, initial history, and `InventoryReservationRequested` Outbox event.
4. Return `202 Accepted`.
5. On `InventoryReserved`, persist Saga transition and `PaymentRequested` Outbox event.
6. On `PaymentSucceeded`, persist result and `InventoryCommitRequested` Outbox event.
7. On `InventoryCommitted`, atomically mark order `CONFIRMED`, Saga `COMPLETED`, append history, and create `OrderConfirmed` outbox event.

### Failure / compensation
- `InventoryReservationFailed`: mark order `REJECTED`; do not request payment.
- `PaymentFailed`: mark order `COMPENSATING`, publish `InventoryReleaseRequested`; mark order `FAILED` only after `InventoryReleased`.
- Payment timeout/unknown result: do not release inventory or charge again blindly; reconcile payment by order ID/idempotency key.
- Inventory commit transient failure: retry idempotent commit; do not confirm early. If commit is definitively impossible after payment succeeds, add a refund compensation flow as a later extension.

### Consumer transaction algorithm
For each Inventory/Payment event: validate envelope; begin DB transaction; check `processed_events`; lock/order-version check Saga; reject stale/out-of-order transition without regressing state; update order/Saga/history; insert any next command into Outbox; insert processed event; commit; only then acknowledge Kafka offset.

### Reconciliation
A scheduled job scans old RUNNING/COMPENSATING Saga rows. It checks current step and retry policy, queries Payment for ambiguous outcomes, retries safe idempotent commands, and surfaces exhausted cases as `REQUIRES_ATTENTION`. Make the job multi-replica safe with row claims/locks.

### Idempotency
Use unique `(customer_id, idempotency_key)` plus a deterministic request hash. Same key + same body returns the existing order; same key + different body returns 409. The client never supplies price. The order stores immutable SKU/name/price/product-version snapshots.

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

Create happy-path order; unknown/inactive product; Product timeout; same idempotency key/body; same key/different body; duplicate inventory result; out-of-order payment result; inventory rejection; payment failure and release; payment success then inventory commit; Order Service crash/restart; stale Saga reconciliation; concurrent events for same order; verify no order confirmation before InventoryCommitted.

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

- `SERVER_PORT=8083`
- `SPRING_DATASOURCE_URL` for this service's own database only.
- `SPRING_DATASOURCE_USERNAME` / `SPRING_DATASOURCE_PASSWORD` from environment or local secrets.
- `SPRING_FLYWAY_ENABLED=true`
- `MANAGEMENT_ENDPOINTS_WEB_EXPOSURE_INCLUDE=health,info,metrics,prometheus` (expose only what is needed locally).
- `SPRING_KAFKA_BOOTSTRAP_SERVERS` configured for the local broker.
- `PRODUCT_SERVICE_BASE_URL=http://localhost:8081`

## 11. Implementation notes for Codex / developer

Implement only this service. Do not generate or modify the other four services as part of this task. Follow the API, schema, state transitions, and acceptance criteria in this document. Create DTOs, entities, repositories, services, controllers/consumers, Flyway scripts, unit tests, PostgreSQL integration tests, and a README. When a contract is ambiguous, preserve service ownership and at-least-once/idempotent semantics rather than introducing direct cross-database access.
