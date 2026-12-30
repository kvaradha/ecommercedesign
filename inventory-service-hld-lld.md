# Inventory Service — Detailed HLD and LLD

**Service:** `inventory-service`  
**Port:** `8082`  
**Database:** `inventory_db`  
**Status:** Baseline implementation specification for v1

## 1. Purpose and ownership

Order supplies requested quantities and calculates checkout totals from Product unit prices. Inventory checks available stock and records reserved quantities.

Owns stock balances, reservation headers/items, reservation lifecycle, controlled stock adjustments, and append-only stock movement history. It stores product IDs as external references and has no dependency on Product DB.

### Dependencies and interactions

Admin/client REST for stock setup and reads; Kafka commands from Order Service; Kafka result events to Order Service; PostgreSQL; Kafka broker.

### Functional requirements

- Set opening stock and perform reason-coded stock adjustments.
- Return available/reserved quantities and reservation details.
- Consume reserve, release, and commit commands.
- Reserve all order lines or none.
- Prevent overselling under concurrent orders.
- Deduplicate commands and publish durable result events.
- Record each stock movement for auditability.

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

Owns stock balances, reservation headers/items, reservation lifecycle, controlled stock adjustments, and append-only stock movement history. It stores product IDs as external references and has no dependency on Product DB.

### Communication design

Reserve/release/commit are Kafka-driven internal commands. REST is reserved for stock administration and read-only queries. This avoids two competing mutation paths for the same reservation lifecycle.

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

## 6.2 Inventory database (`inventory_db`)

### Table: `inventory_stock`

| Column | Type | Rules | Purpose |
|---|---|---|---|
| `product_id` | UUID | PK | External product identifier; no cross-DB FK |
| `available_quantity` | INTEGER | NOT NULL, >= 0 | Sellable quantity |
| `reserved_quantity` | INTEGER | NOT NULL, >= 0 | Held for pending orders |
| `version` | BIGINT | NOT NULL | Optimistic version/audit |
| `updated_at` | TIMESTAMPTZ | NOT NULL | Last update |

### Table: `inventory_reservations`

One header per order in v1. A unique `order_id` makes the reservation operation idempotent at the business level.

| Column | Type | Rules | Purpose |
|---|---|---|---|
| `id` | UUID | PK | Reservation ID |
| `order_id` | UUID | NOT NULL, UNIQUE | Owning order identifier |
| `status` | VARCHAR(20) | RESERVED/RELEASED/COMMITTED/REJECTED | Lifecycle |
| `expires_at` | TIMESTAMPTZ | nullable | Reservation expiry/reconciliation |
| `created_at` | TIMESTAMPTZ | NOT NULL | Creation time |
| `updated_at` | TIMESTAMPTZ | NOT NULL | Update time |

### Table: `inventory_reservation_items`

| Column | Type | Rules | Purpose |
|---|---|---|---|
| `id` | UUID | PK | Row ID |
| `reservation_id` | UUID | FK to reservation | Parent reservation |
| `product_id` | UUID | NOT NULL | External product ID |
| `quantity` | INTEGER | NOT NULL, > 0 | Reserved units |
| `created_at` | TIMESTAMPTZ | NOT NULL | Creation time |

Unique `(reservation_id, product_id)`.

### Table: `inventory_movements`

Append-only audit record for stock changes. `available_delta` and `reserved_delta` describe the change applied to the corresponding balances.

| Column            | Type         | Rules               | Purpose                                    |
| ----------------- | ------------ | ------------------- | ------------------------------------------ |
| `id`              | UUID         | PK                  | Movement ID                                |
| `product_id`      | UUID         | NOT NULL            | Product identifier                         |
| `order_id`        | UUID         | nullable            | Related order                              |
| `reservation_id`  | UUID         | nullable            | Related reservation                        |
| `movement_type`   | VARCHAR(30)  | NOT NULL            | STOCK_ADJUSTED/RESERVED/RELEASED/COMMITTED |
| `available_delta` | INTEGER      | NOT NULL, default 0 | Available balance delta                    |
| `reserved_delta`  | INTEGER      | NOT NULL, default 0 | Reserved balance delta                     |
| `reason`          | VARCHAR(200) | nullable            | Business reason                            |
| `created_at`      | TIMESTAMPTZ  | NOT NULL            | Movement time                              |

```sql
CREATE TABLE inventory_stock (
    product_id UUID PRIMARY KEY,
    available_quantity INTEGER NOT NULL CHECK (available_quantity >= 0),
    reserved_quantity INTEGER NOT NULL DEFAULT 0 CHECK (reserved_quantity >= 0),
    version BIGINT NOT NULL DEFAULT 0,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE inventory_reservations (
    id UUID PRIMARY KEY,
    order_id UUID NOT NULL UNIQUE,
    status VARCHAR(20) NOT NULL CHECK (status IN ('RESERVED','RELEASED','COMMITTED','REJECTED')),
    expires_at TIMESTAMPTZ,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE inventory_reservation_items (
    id UUID PRIMARY KEY,
    reservation_id UUID NOT NULL REFERENCES inventory_reservations(id),
    product_id UUID NOT NULL,
    quantity INTEGER NOT NULL CHECK (quantity > 0),
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    CONSTRAINT uk_reservation_product UNIQUE (reservation_id, product_id)
);

CREATE TABLE inventory_movements (
    id UUID PRIMARY KEY,
    product_id UUID NOT NULL,
    order_id UUID,
    reservation_id UUID,
    movement_type VARCHAR(30) NOT NULL CHECK (movement_type IN ('STOCK_ADJUSTED','RESERVED','RELEASED','COMMITTED')),
    available_delta INTEGER NOT NULL DEFAULT 0,
    reserved_delta INTEGER NOT NULL DEFAULT 0,
    reason VARCHAR(200),
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);
CREATE INDEX idx_reservations_status_expiry ON inventory_reservations(status, expires_at);
CREATE INDEX idx_reservation_items_product ON inventory_reservation_items(product_id);
CREATE INDEX idx_movements_product_time ON inventory_movements(product_id, created_at);
CREATE INDEX idx_movements_order ON inventory_movements(order_id);
```

### Inventory arithmetic and transaction rules

For reserve quantity `q`:

```sql
UPDATE inventory_stock
SET available_quantity = available_quantity - :q,
    reserved_quantity = reserved_quantity + :q,
    version = version + 1,
    updated_at = NOW()
WHERE product_id = :productId
  AND available_quantity >= :q;
```

The update must affect exactly one row. Zero rows means missing stock record or insufficient stock. In Java, throw a domain exception and roll back the entire transaction for all order lines.

For release quantity `q`:

```sql
UPDATE inventory_stock
SET available_quantity = available_quantity + :q,
    reserved_quantity = reserved_quantity - :q,
    version = version + 1,
    updated_at = NOW()
WHERE product_id = :productId
  AND reserved_quantity >= :q;
```

For commit quantity `q`:

```sql
UPDATE inventory_stock
SET reserved_quantity = reserved_quantity - :q,
    version = version + 1,
    updated_at = NOW()
WHERE product_id = :productId
  AND reserved_quantity >= :q;
```

The commit does not increase or decrease available quantity. Available quantity was already reduced during reserve.

For a multi-item order:

1. Deduplicate the command by `eventId` and check the reservation by `orderId`.
2. Validate all product stock rows exist.
3. Process product IDs in deterministic sorted order to reduce deadlock risk.
4. Apply each conditional update and insert reservation items/movements in one database transaction.
5. If any item fails, roll back all stock changes and record a rejected result in a separate safe transaction/handling path so the failure event can still be emitted.
6. Insert the result event in the Outbox in the same transaction as the successful business change.

Be deliberate about rejected-command persistence: do not insert a `processed_events` row and then roll back the business transaction if doing so prevents the failure result from being published. The final implementation should persist either the successful operation or a durable rejection outcome plus the inbox record and outbox result atomically.

A reservation expiry worker is a later feature. It must not release a reservation merely because a timestamp elapsed if payment outcome is still ambiguous. Coordinate expiry with Order/Payment reconciliation.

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

## 7.2 Inventory Service (port 8082)

| Method | Path | Purpose | Success |
|---|---|---|---|
| PUT | `/api/inventory/{productId}/stock` | Create/set opening stock for local setup | 200/201 |
| POST | `/api/inventory/{productId}/adjustments` | Add/remove stock with reason | 200 |
| GET | `/api/inventory/{productId}` | Retrieve stock summary | 200 |
| GET | `/api/inventory/reservations?orderId={orderId}` | Inspect an order reservation | 200 |
| GET | `/actuator/health` | Health check | 200 |

Example stock setup:

```json
{ "availableQuantity": 10 }
```

Example adjustment:

```json
{ "quantityDelta": 5, "reason": "Initial replenishment" }
```

Example stock response:

```json
{
  "productId": "product-uuid-1",
  "availableQuantity": 10,
  "reservedQuantity": 0,
  "updatedAt": "2026-12-23T14:00:00Z"
}
```

Reservation, release, and commit are internal Kafka-driven operations in v1, not public REST operations. Protect stock setup/adjustment endpoints; they are administrative functions.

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

### Event routing for Inventory Service

- Consumes `InventoryReservationRequested`, `InventoryReleaseRequested`, and `InventoryCommitRequested` from `inventory.commands.v1`.
- Publishes `InventoryReserved`, `InventoryReservationFailed`, `InventoryReleased`, and `InventoryCommitted` to `inventory.events.v1`.
- Uses `orderId` as the Kafka record key.

## 6. Low-Level Design (LLD)

# 9.2 Inventory Service LLD

## Responsibilities

- Set initial stock and adjust stock with an audit reason.
- Expose current stock summary.
- Consume reserve/release/commit commands.
- Guarantee all-or-nothing reservation for an order.
- Deduplicate messages and operations.
- Publish reservation outcomes via Outbox.
- Maintain movement history.

## Suggested packages

```text
com.learning.inventory
  InventoryApplication.java
  controller/
    InventoryQueryController.java
    InventoryAdminController.java
  service/
    InventoryQueryService.java
    InventoryAdjustmentService.java
    InventoryReservationService.java
    InventoryCommandHandler.java
  repository/
    InventoryStockRepository.java
    InventoryReservationRepository.java
    InventoryReservationItemRepository.java
    InventoryMovementRepository.java
    ProcessedEventRepository.java
    OutboxEventRepository.java
  entity/
    InventoryStockEntity.java
    InventoryReservationEntity.java
    InventoryReservationItemEntity.java
    InventoryMovementEntity.java
    ProcessedEventEntity.java
    OutboxEventEntity.java
  messaging/
    InventoryCommandConsumer.java
    InventoryEventPublisher.java
    InventoryOutboxPublisher.java
    event/
  config/
  exception/
```

## Reserve algorithm (all order lines or none)

1. Deserialize and validate command (non-empty items; all quantities > 0).
2. Start local DB transaction.
3. Check whether command `eventId` is already in `processed_events`. If yes, do not reapply business effects; if necessary, ensure the previously stored outcome can be replayed/re-published.
4. Check `inventory_reservations` by `order_id`. If a completed reservation operation exists, return/re-publish its current result rather than subtracting stock again.
5. Normalize duplicate product IDs and sort IDs deterministically.
6. For each product, apply the conditional SQL update requiring enough available stock.
7. If any update affects zero rows, roll back every stock update made for this reservation. Persist a durable rejection result and inbox/dedup record atomically in an outcome transaction, then publish `InventoryReservationFailed` from Outbox.
8. If all updates succeed, insert reservation header and all reservation items.
9. Insert one movement per item (`available_delta = -quantity`, `reserved_delta = +quantity`).
10. Insert `processed_events` row and `InventoryReserved` outbox row.
11. Commit transaction.
12. Outbox publisher sends the result event.

Implementation note: a clean way to support all-or-nothing behaviour and durable rejection is to perform the stock-reservation attempt in a transaction that rolls back all stock changes on insufficiency, then persist the rejection event and deduplication outcome in a separate transaction. Ensure the Kafka offset is not acknowledged until the durable result is stored. A second delivery must find the recorded command outcome and must not repeat the attempt.

## Release algorithm

- Load reservation by order ID and lock it for update.
- If already RELEASED, return success idempotently.
- If COMMITTED, reject release as an invalid state (unless a separate restock/refund workflow is explicitly modelled).
- If RESERVED, update each stock row (`available += q`, `reserved -= q`) with a guard `reserved_quantity >= q`.
- Record RELEASED movements, change reservation status, record inbox, insert `InventoryReleased` Outbox event, commit.

## Commit algorithm

- Load reservation by order ID and lock it.
- If already COMMITTED, return success idempotently.
- If RELEASED or REJECTED, reject the command as an invalid transition.
- If RESERVED, update each stock row (`reserved -= q`) with a guard `reserved_quantity >= q`; do not alter available quantity.
- Record COMMITTED movements, update reservation status, record inbox, insert `InventoryCommitted` Outbox event, commit.

## Inventory concurrency considerations

- Conditional `UPDATE` is the primary oversell guard; do not use `SELECT` then unguarded `UPDATE`.
- Use one transaction for all lines of an order.
- Process product IDs in deterministic order to reduce deadlocks.
- Configure a bounded transaction timeout.
- Retry deadlock/serialization failures only a small number of times with jitter; the operation must remain idempotent.
- Add a concurrency integration test where two orders compete for the final unit. Exactly one order should reserve it.

## Inventory Service acceptance criteria

- Stock cannot become negative.
- Reserve operation reserves all items or none.
- Duplicate command does not change stock twice.
- Release restores available stock once.
- Commit consumes reserved stock once.
- Invalid state transitions are rejected safely.
- Every stock movement is auditable.
- All generated result events are durable in Outbox.

## 7. Service-specific implementation rules

### Inventory command/result contract
Topic `inventory.commands.v1` receives `InventoryReservationRequested`, `InventoryReleaseRequested`, and `InventoryCommitRequested`. Topic `inventory.events.v1` publishes `InventoryReserved`, `InventoryReservationFailed`, `InventoryReleased`, and `InventoryCommitted`. Each command/result includes `orderId`, event ID, correlation ID, and causation ID.

### Reservation lifecycle
`RESERVED` may transition to either `RELEASED` or `COMMITTED`, exactly once. `RELEASED`, `COMMITTED`, and `REJECTED` are terminal for v1. A reservation expiry timestamp is for reconciliation/cleanup; expiry must not silently race with a payment operation. Use a coordinated Saga decision before releasing timed-out holds.

### Atomic reserve algorithm
Within one DB transaction, process product IDs in sorted order. For each line, execute a conditional update `available_quantity >= requested_quantity`. If any line fails, roll back all balance updates and persist a durable rejection/deduplication outcome in a follow-up transaction. If all succeed, create reservation header and items, movement rows, processed-event row, and `InventoryReserved` outbox event in the same commit.

```sql
UPDATE inventory_stock
SET available_quantity = available_quantity - :quantity,
    reserved_quantity = reserved_quantity + :quantity,
    version = version + 1, updated_at = NOW()
WHERE product_id = :productId
  AND available_quantity >= :quantity;
```

A row count of one means success; zero means missing stock record or insufficient availability. Do not use SELECT then unguarded UPDATE.

### Release / commit
Release: lock reservation header; if already RELEASED, return idempotent success; if COMMITTED, reject transition; for RESERVED, add quantities back to available and subtract from reserved with guards, record movements, update status, inbox, and `InventoryReleased` outbox in one transaction.

Commit: lock reservation; if already COMMITTED, return idempotent success; if not RESERVED, reject; subtract from reserved only (available was reduced at reserve time), record movements, update status, inbox, and `InventoryCommitted` outbox in one transaction.

### Outbox/Inbox
Inventory is both a Kafka consumer and producer. It needs `processed_events` and `outbox_events`. The stock/reservation update, inbox insert, and result outbox insert must commit atomically. The outbox publisher sends result events after commit. Duplicate delivery is expected and must not subtract stock twice.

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

Opening stock and adjustment; invalid negative balance; reserve one item; multi-item all-or-none rollback; two orders contend for final unit; duplicate reserve/release/commit commands; release then re-reserve; reject release after commit; reject commit after release; verify movement ledger and durable result Outbox.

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

- `SERVER_PORT=8082`
- `SPRING_DATASOURCE_URL` for this service's own database only.
- `SPRING_DATASOURCE_USERNAME` / `SPRING_DATASOURCE_PASSWORD` from environment or local secrets.
- `SPRING_FLYWAY_ENABLED=true`
- `MANAGEMENT_ENDPOINTS_WEB_EXPOSURE_INCLUDE=health,info,metrics,prometheus` (expose only what is needed locally).
- `SPRING_KAFKA_BOOTSTRAP_SERVERS` configured for the local broker.

## 11. Implementation notes for Codex / developer

Implement only this service. Do not generate or modify the other four services as part of this task. Follow the API, schema, state transitions, and acceptance criteria in this document. Create DTOs, entities, repositories, services, controllers/consumers, Flyway scripts, unit tests, PostgreSQL integration tests, and a README. When a contract is ambiguous, preserve service ownership and at-least-once/idempotent semantics rather than introducing direct cross-database access.
