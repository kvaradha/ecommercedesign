# Product Service — Detailed HLD and LLD

**Service:** `product-service`  
**Port:** `8081`  
**Database:** `product_db`  
**Status:** Baseline implementation specification for v1

## 1. Purpose and ownership

Owns product identity, SKU, description, category, current unit price, currency, active/inactive status, and product version. It does not own stock or order state.

### Dependencies and interactions

Client/Postman over REST; Order Service over the internal batch-quote REST API; PostgreSQL only. No Kafka dependency in v1.

### Functional requirements

- Create, retrieve, update, deactivate, and paginated-search products.
- Enforce unique SKU and valid price/currency/status.
- Return a batch quote for all requested active products, including unit price, currency, and product version.
- Do not expose inventory quantity or mutate stock.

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

Owns product identity, SKU, description, category, current unit price, currency, active/inactive status, and product version. It does not own stock or order state.

### Communication design

Product is synchronous because clients need immediate product responses and Order Service must obtain product validity/pricing before it persists an order. The batch quote endpoint reduces N+1 network calls.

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

## 6.1 Product database (`product_db`)

### Table: `products`

| Column | Type | Rules | Purpose |
|---|---|---|---|
| `id` | UUID | PK | Product ID |
| `sku` | VARCHAR(64) | NOT NULL, UNIQUE | Business SKU |
| `name` | VARCHAR(200) | NOT NULL | Product name |
| `description` | TEXT | nullable | Description |
| `category` | VARCHAR(100) | nullable | Category |
| `unit_price` | NUMERIC(12,2) | NOT NULL, >= 0 | Current price |
| `currency` | CHAR(3) | NOT NULL, default INR | Currency |
| `status` | VARCHAR(20) | ACTIVE/INACTIVE | Sellability |
| `version` | BIGINT | NOT NULL, default 0 | Optimistic version |
| `created_at` | TIMESTAMPTZ | NOT NULL | Creation timestamp |
| `updated_at` | TIMESTAMPTZ | NOT NULL | Last update |

```sql
CREATE TABLE products (
    id UUID PRIMARY KEY,
    sku VARCHAR(64) NOT NULL UNIQUE,
    name VARCHAR(200) NOT NULL,
    description TEXT,
    category VARCHAR(100),
    unit_price NUMERIC(12,2) NOT NULL CHECK (unit_price >= 0),
    currency CHAR(3) NOT NULL DEFAULT 'INR',
    status VARCHAR(20) NOT NULL CHECK (status IN ('ACTIVE', 'INACTIVE')),
    version BIGINT NOT NULL DEFAULT 0,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);
CREATE INDEX idx_products_status ON products(status);
CREATE INDEX idx_products_category ON products(category);
```

Rules:

- Deactivate a product rather than deleting it if it has been ordered historically.
- The Product Service returns price and version in the quote response.
- A quote is a point-in-time price response; v1 does not lock the price for a time window. Order Service snapshots the returned price immediately.

## 4. REST API specification

## 7.1 Product Service (port 8081)

| Method | Path | Purpose | Success |
|---|---|---|---|
| POST | `/api/products` | Create product | 201 |
| GET | `/api/products/{productId}` | Retrieve product | 200 |
| GET | `/api/products` | Search/list with pagination | 200 |
| PATCH | `/api/products/{productId}` | Update mutable fields/price/status | 200 |
| POST | `/internal/products/quote` | Batch validate and quote products | 200 |
| GET | `/actuator/health` | Health check | 200 |

### Create product request

```json
{
  "sku": "LAPTOP-001",
  "name": "Lenovo Laptop",
  "description": "16GB RAM, 512GB SSD",
  "category": "LAPTOP",
  "unitPrice": 50000.00,
  "currency": "INR"
}
```

Response includes `id`, `sku`, `name`, `unitPrice`, `currency`, `status`, `version`, `createdAt`, and `updatedAt`.

### Update product

GET returns the current version. PATCH requires that version, for example `{"version": 0, "unitPrice": 51000.00}`. Return the updated product with its new version.

### Batch quote request

```json
{
  "productIds": ["11111111-1111-4111-8111-111111111111"]
}
```

### Batch quote response

```json
{
  "items": [
    {
      "productId": "11111111-1111-4111-8111-111111111111",
      "sku": "LAPTOP-001",
      "name": "Lenovo Laptop",
      "unitPrice": 50000.00,
      "currency": "INR",
      "productVersion": 0
    }
  ]
}
```

Rules:

- Require a nonempty list of distinct UUIDs. Reject the whole batch for unknown or inactive products. Return one item per requested ID.
- Return all invalid product IDs in a documented error response where possible.
- Represent unit prices using `BigDecimal` in Java.
- Apply pagination to list/search endpoints; do not return an unbounded product collection.
- Use optimistic locking/version check for concurrent product changes.

## 5. Kafka integration and event contracts

**No Kafka integration is required in v1.** Product Service is queried synchronously by Order Service through `POST /internal/products/quote`. Keep catalogue ownership independent of stock and orders.

### Internal quote contract

Request:

```json
{
  "productIds": ["11111111-1111-4111-8111-111111111111"]
}
```

Each item contains productId, sku, name, unitPrice, currency and productVersion. Order supplies quantities locally and calculates totals.

## 6. Low-Level Design (LLD)

# 9.1 Product Service LLD

## Responsibilities

- Validate product create/update requests.
- Maintain product details and current price.
- Enforce unique SKU and valid price/currency/status.
- Expose product lookup and paginated search.
- Provide a batch quote endpoint for Order Service.
- Return product version for snapshot/audit purposes.

## Suggested packages

```text
com.learning.product
  ProductApplication.java
  controller/
    ProductController.java
    InternalProductQuoteController.java
  service/
    ProductService.java
    ProductQuoteService.java
  repository/
    ProductRepository.java
  entity/
    ProductEntity.java
  dto/
    CreateProductRequest.java
    UpdateProductRequest.java
    ProductResponse.java
    ProductQuoteRequest.java
    ProductQuoteResponse.java
  mapper/
    ProductMapper.java
  exception/
    ProductNotFoundException.java
    DuplicateSkuException.java
    GlobalExceptionHandler.java
  config/
```

## Core service methods

```java
ProductResponse createProduct(CreateProductRequest request);
ProductResponse getProduct(UUID productId);
Page<ProductResponse> searchProducts(String query, String category, Pageable pageable);
ProductResponse updateProduct(UUID productId, UpdateProductRequest request);
ProductQuoteResponse quoteProducts(ProductQuoteRequest request);
```

## Validation

- SKU and name are mandatory.
- Unit price must be non-negative; consider requiring strictly positive price for normal retail items.
- Currency must be a supported three-letter code (v1: INR only).
- Require distinct IDs in a nonempty batch.
- All requested products must exist and be ACTIVE.


## Concurrency

Map products.version with JPA `@Version`. Require a non-negative Long version in UpdateProductRequest (400 if missing or invalid). Within a transaction compare it with the loaded version before applying mutable fields. JPA checks and increments the version at flush. Return 409 Conflict for a stale client version or an optimistic locking failure at flush or commit. Roll back and let the editor reload before resubmitting.

## Product Service acceptance criteria

- Can create a product with a unique SKU.
- Duplicate SKU returns a controlled conflict response.
- Can retrieve by UUID and list with pagination.
- Can deactivate a product; inactive products are rejected by quote.
- Batch quote returns current unit prices and product versions.
- Invalid product ID is rejected with useful error details.
- Flyway creates schema from an empty database.
- Unit and PostgreSQL integration tests pass.

## 7. Service-specific implementation rules

### Product quote consistency
The quote is a point-in-time read, not a price reservation. Order Service snapshots the returned name, SKU, product version, unit price, and its own requested quantity into `order_items`, with currency on `orders`. If a price changes immediately after quote, the order still uses the returned snapshot.

### Optional Redis phase
After correctness is tested, add cache-aside for product reads/quotes with a short TTL and explicit invalidation after product updates/deactivation. Redis must never be the source of truth; PostgreSQL remains authoritative.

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

Create product; duplicate SKU; retrieve missing product; paginate/filter; update with matching, missing and stale versions; race two edits against one version and expect one success and one 409; deactivate then quote; batch quote several products; reject inactive/unknown product and duplicate IDs; verify exact ID coverage and unit price precision.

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

- `SERVER_PORT=8081`
- `SPRING_DATASOURCE_URL` for this service's own database only.
- `SPRING_DATASOURCE_USERNAME` / `SPRING_DATASOURCE_PASSWORD` from environment or local secrets.
- `SPRING_FLYWAY_ENABLED=true`
- `MANAGEMENT_ENDPOINTS_WEB_EXPOSURE_INCLUDE=health,info,metrics,prometheus` (expose only what is needed locally).

## 11. Implementation notes for Codex / developer

Implement only this service. Do not generate or modify the other four services as part of this task. Follow the API, schema, state transitions, and acceptance criteria in this document. Create DTOs, entities, repositories, services, controllers/consumers, Flyway scripts, unit tests, PostgreSQL integration tests, and a README. When a contract is ambiguous, preserve service ownership and at-least-once/idempotent semantics rather than introducing direct cross-database access.
