# System Design Specification: Elite E-Commerce Backend System
**Author:** Senior Distributed Systems Engineer (15+ Years Experience)  
**Target Audience:** FAANG+ / High-Scale Product Company System Design Interview  

---

## 1. Assumptions & Scale Estimates

To build a production-grade system, we must first establish the quantitative boundaries of the platform. We design for a global, high-scale e-commerce platform during peak promotional events (e.g., Black Friday, flash sales).

### Traffic & Scale Assumptions
*   **Daily Active Users (DAU):** 10,000,000 (10M)
*   **Read-to-Write Ratio:** 10:1 (Read-heavy for catalog browsing; write-heavy for cart reservations and checkouts).
*   **Average Daily Orders:** 1,000,000 (1M) orders per day.
*   **Peak Traffic Multiplier:** 5x average traffic (5M orders during peak promotional hours).
*   **Average Items per Order:** 2.5 items.
*   **Average Payload Sizes:**
    *   Product metadata query response: 2 KB.
    *   Checkout / Order creation request: 1 KB.

### Quantitative Computations (Back-of-the-Envelope)
*   **Average Order Creation Rate (Writes):**
    $$\text{Average QPS} = \frac{1,000,000 \text{ orders}}{86,400 \text{ seconds}} \approx 11.57 \text{ orders/second}$$
*   **Peak Order Creation Rate (5x Surge):**
    $$\text{Peak Write QPS} = 11.57 \times 5 \approx 57.85 \text{ orders/second}$$
*   **Inventory Reservation Peak QPS:** 
    Since users browse, add to cart, and check inventory availability at a higher rate than completed purchases, we assume a reservation-to-checkout ratio of 5:1.
    $$\text{Peak Inventory Reservation QPS} = 57.85 \times 5 \approx 290 \text{ reservation requests/second}$$
*   **Product Catalog Read QPS (Average & Peak):**
    $$\text{Average Read QPS} = 11.57 \times 10 \approx 115.7 \text{ reads/second}$$
    $$\text{Peak Read QPS} = 115.7 \times 5 \approx 578.5 \text{ reads/second}$$
    *Note: During flash sales, search and product detail hits can spike up to $50,000 \text{ QPS}$. We design the core API gateway and caching layer to sustain $100,000 \text{ read QPS}$ at the edge.*

### Storage Estimation (Per Year)
*   **Users Table:** $50,000,000 \text{ total users} \times 500 \text{ bytes} \approx 25 \text{ GB}$.
*   **Orders Table:** $365,000,000 \text{ orders/year} \times 1 \text{ KB} \approx 365 \text{ GB/year}$.
*   **OrderItems Table:** $365,000,000 \text{ orders} \times 2.5 \text{ items/order} \times 200 \text{ bytes} \approx 182.5 \text{ GB/year}$.
*   **Payments Table:** $365,000,000 \text{ payments/year} \times 300 \text{ bytes} \approx 109.5 \text{ GB/year}$.
*   **Total Primary Database Storage (Annual Growth):** $\approx 682 \text{ GB/year}$.
    *Decision: Sharding is necessary not due to raw storage limits of a single MySQL instance (~3-5 TB), but due to IOPS limits, write transaction lock contention, and the blast radius of single-point-of-failure database nodes.*

---

## 2. High-Level Architecture Diagram

This architecture prioritizes decoupling of read and write paths (CQRS pattern) and leverages edge computing (CDN) to offload catalog views, while directing write traffic to optimized, low-latency C++ services.

### Request Flow
1.  **Ingress:** The client (browser/mobile app) resolves IP via GeoDNS and connects to the **CDN** (Cloudflare/Akamai) for static assets and edge-cached product details.
2.  **Routing & Security:** Dynamic API requests bypass the CDN cache and hit the **Anycast Load Balancer** (L4/IPVS), which routes to the **API Gateway** (Envoy-based) for TLS termination, JWT verification, rate limiting, and path-routing.
3.  **Application Tier:** Envoy forwards gRPC/HTTP requests to stateless C++ microservices:
    *   *Product Service:* Manages product details, categories.
    *   *Inventory Service:* Fast, in-memory stock checks and transactional reservations.
    *   *Order Service:* Handles checkout state transitions, updates customer orders.
    *   *Payment Service:* Interacts with external gateways (Stripe, Adyen).
4.  **Data Tier:**
    *   Reads are directed to **Redis Clusters** (Cache-aside for catalog; Write-through/Lua for inventory locks).
    *   Writes are committed to the **MySQL Shard Layer** via a proxy middleware (Vitess/ProxySQL).
    *   Asynchronous event processing is handled by **Apache Kafka**.

### Visual Representation

```
[ Client (Browser / Mobile App) ]
               │
               ▼
   [ GeoDNS / CDN (Edge Cache) ]  ────── (Cached Reads) ──────► [ Local CDN Store ]
               │
       (Dynamic Requests)
               │
               ▼
     [ L4 Load Balancer (IPVS) ]
               │
               ▼
     [ L7 API Gateway (Envoy) ]  ◄───► [ Auth / OAuth2 Service ]
               │
               ├────────────────────────┬────────────────────────┐
               ▼                        ▼                        ▼
      [ Product Service ]      [ Inventory Service ]    [ Order Service ]
            (C++)                      (C++)                  (C++)
               │                        │                        │
               ├───────────┬────────────┼───────────┬────────────┤
               ▼           ▼            ▼           ▼            ▼
         [ Redis L1 ]  [ Redis L2 ]  [ Kafka ]  [ Vitess DB Proxy ]
         (Catalog)     (Inventory)   (Broker)            │
                                       │                 ▼
                                       │         [ MySQL Shards ]
                                       ▼       (Primary + Replicas)
                               [ Outbox Workers / Consumers ]
                                       │
                                       ▼
                              [ Payment Service ] ──► [ Stripe / Adyen ]
```

---

## 3. API Boundaries

To enforce loose coupling, we define strict gRPC (preferred for internal RPC) and REST (for client-to-gateway) interface boundaries.

### 1. Catalog Read Interface (REST)
*   **Endpoint:** `GET /v1/products/{id}`
*   **Request Headers:**
    *   `Accept: application/json`
    *   `If-None-Match: "W/\"50bf-cc0b5442\""` (Entity Tag for browser cache)
*   **Response Payload:**
    ```json
    {
      "product_id": "prod_987654321",
      "name": "Performance Engineered Carbon Bicycle",
      "description": "Ultra-lightweight aerospace-grade carbon frame road bike.",
      "price": 2499.99,
      "currency": "USD",
      "categories": [
        {"id": "cat_102", "name": "Bicycles"}
      ],
      "attributes": {
        "weight": "6.8kg",
        "frame_size": "56cm"
      },
      "sku": "BIKE-CARB-56",
      "status": "AVAILABLE"
    }
    ```
*   **Status Codes:** `200 OK`, `304 Not Modified`, `404 Not Found`, `503 Service Unavailable`.
*   **Target Latency:** $P_{99} < 10 \text{ ms}$ (cached), $P_{99} < 35 \text{ ms}$ (cache-miss DB fetch).

### 2. Inventory Reservation Interface (gRPC / Internal)
*   **Service Name:** `InventoryService.ReserveStock`
*   **Request Payload (Protobuf):**
    ```protobuf
    message ReserveStockRequest {
      string reservation_id = 1; // Unique UUID generated by client to ensure idempotency
      string product_id = 2;
      uint32 quantity = 3;
      string user_id = 4;
      uint32 ttl_seconds = 5;    // Time window to complete payment (typically 900s / 15m)
    }
    ```
*   **Response Payload (Protobuf):**
    ```protobuf
    message ReserveStockResponse {
      enum Status {
        SUCCESS = 0;
        OUT_OF_STOCK = 1;
        INSUFFICIENT_STOCK = 2;
        DUPLICATE_REQUEST = 3;
      }
      Status status = 1;
      string reservation_id = 2;
      uint32 reserved_quantity = 3;
      int64 expires_at = 4;      // Epoch timestamp
    }
    ```
*   **Target Latency:** $P_{99} < 15 \text{ ms}$ (executed in memory via Redis Lua Scripting).

### 3. Order Placement Interface (REST / External)
*   **Endpoint:** `POST /v1/orders`
*   **Request Headers:**
    *   `Content-Type: application/json`
    *   `X-Idempotency-Key: idemp_112233445566` (Required header)
    *   `Authorization: Bearer <JWT>`
*   **Request Payload:**
    ```json
    {
      "reservation_id": "res_8877665544",
      "shipping_address_id": "addr_998877",
      "payment_method_id": "pm_554433",
      "items": [
        {
          "product_id": "prod_987654321",
          "quantity": 1,
          "price_declared": 2499.99
        }
      ]
    }
    ```
*   **Response Payload:**
    ```json
    {
      "order_id": "ord_5544332211",
      "status": "PENDING_PAYMENT",
      "total_amount": 2499.99,
      "created_at": 1782759870
    }
    ```
*   **Status Codes:** `202 Accepted` (Order processed asynchronously via Kafka), `400 Bad Request`, `409 Conflict` (Idempotency key violation), `422 Unprocessable Entity` (Inventory expired).
*   **Target Latency:** $P_{99} < 50 \text{ ms}$ (Validated, pushed to Kafka queue, client polled or websocket notified of final status).

---

## 4. 3NF MySQL ER Design with Indexing Rationale

To maintain strict data integrity for critical financial and transactional operations, we use a fully normalized 3NF relational schema in InnoDB (MySQL).

```mermaid
erDiagram
    users ||--o{ orders : "places"
    categories ||--o{ products : "contains"
    products ||--|| inventory : "has stock"
    orders ||--|{ order_items : "contains"
    products ||--o{ order_items : "ordered in"
    orders ||--|| payments : "paid by"

    users {
        bigint id PK "Auto-Increment / Snowflake"
        varchar email UK
        varchar password_hash
        varchar first_name
        varchar last_name
        timestamp created_at
        timestamp updated_at
    }

    categories {
        bigint id PK
        bigint parent_id FK "Self-reference"
        varchar name
        timestamp created_at
    }

    products {
        bigint id PK
        bigint category_id FK
        varchar sku UK
        varchar name
        decimal price
        varchar status
        timestamp created_at
        timestamp updated_at
    }

    inventory {
        bigint product_id PK, FK
        int quantity "Unsigned"
        int reserved_quantity "Unsigned"
        int version "Optimistic Lock Version"
        timestamp updated_at
    }

    orders {
        bigint id PK "Snowflake ID"
        bigint user_id FK
        varchar status "Enum: PENDING, PAID, CANCELLED..."
        decimal total_amount
        varchar idempotency_key UK
        timestamp created_at
        timestamp updated_at
    }

    order_items {
        bigint id PK
        bigint order_id FK
        bigint product_id FK
        int quantity
        decimal unit_price
        timestamp created_at
    }

    payments {
        bigint id PK
        bigint order_id FK, UK
        varchar external_txn_id UK "Stripe / Adyen Transaction ID"
        varchar status "Enum: SUCCESS, FAILED, REFUNDED"
        decimal amount
        timestamp created_at
        timestamp updated_at
    }
```

### Table Definitions & Indexing Rationale

#### 1. `users` Table
```sql
CREATE TABLE users (
    id BIGINT UNSIGNED NOT NULL, -- Snowflake ID (64-bit time-sorted integer)
    email VARCHAR(255) NOT NULL,
    password_hash VARCHAR(255) NOT NULL,
    first_name VARCHAR(100),
    last_name VARCHAR(100),
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP,
    PRIMARY KEY (id),
    UNIQUE KEY uq_email (email)
) ENGINE=InnoDB;
```
*   **Indexing Rationale:** `email` is indexed via a UNIQUE B-Tree. All login and authentication requests resolve users by email. Unique constraint guarantees single identity registration.

#### 2. `products` Table
```sql
CREATE TABLE products (
    id BIGINT UNSIGNED NOT NULL,
    category_id BIGINT UNSIGNED NOT NULL,
    sku VARCHAR(100) NOT NULL,
    name VARCHAR(255) NOT NULL,
    price DECIMAL(12, 2) NOT NULL,
    status VARCHAR(50) NOT NULL DEFAULT 'ACTIVE',
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP,
    PRIMARY KEY (id),
    UNIQUE KEY uq_sku (sku),
    KEY idx_category_status (category_id, status)
) ENGINE=InnoDB;
```
*   **Indexing Rationale:** Composite index `(category_id, status)` prevents table scans when users filter products within a category (e.g., retrieving only `ACTIVE` bikes). Time-sorted PK yields efficient ranges.

#### 3. `inventory` Table
```sql
CREATE TABLE inventory (
    product_id BIGINT UNSIGNED NOT NULL,
    quantity INT UNSIGNED NOT NULL DEFAULT 0,
    reserved_quantity INT UNSIGNED NOT NULL DEFAULT 0,
    version INT UNSIGNED NOT NULL DEFAULT 0,
    updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP,
    PRIMARY KEY (product_id),
    FOREIGN KEY (product_id) REFERENCES products(id) ON DELETE CASCADE
) ENGINE=InnoDB;
```
*   **Indexing Rationale:** The `product_id` is the primary key and foreign key. Optimistic locking is controlled by the `version` column. Since locks operate on single primary keys, we optimize for point updates (`O(1)` index search on InnoDB).

#### 4. `orders` Table
```sql
CREATE TABLE orders (
    id BIGINT UNSIGNED NOT NULL, -- Snowflake ID (Time-ordered, globally unique)
    user_id BIGINT UNSIGNED NOT NULL,
    status VARCHAR(50) NOT NULL DEFAULT 'PENDING',
    total_amount DECIMAL(12, 2) NOT NULL,
    idempotency_key VARCHAR(255) NOT NULL,
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP,
    PRIMARY KEY (id),
    UNIQUE KEY uq_idempotency (idempotency_key),
    KEY idx_user_created (user_id, created_at)
) ENGINE=InnoDB;
```
*   **Indexing Rationale:** 
    *   `uq_idempotency`: Prevents duplicate order processing at the database tier.
    *   `idx_user_created`: A composite index on `(user_id, created_at)` allows instant retrieval of a user's purchase history sorted by newest first, without sorting records in memory (`filesort`).

#### 5. `order_items` Table
```sql
CREATE TABLE order_items (
    id BIGINT UNSIGNED AUTO_INCREMENT NOT NULL,
    order_id BIGINT UNSIGNED NOT NULL,
    product_id BIGINT UNSIGNED NOT NULL,
    quantity INT UNSIGNED NOT NULL,
    unit_price DECIMAL(12, 2) NOT NULL,
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    PRIMARY KEY (id),
    KEY idx_order_id (order_id),
    FOREIGN KEY (order_id) REFERENCES orders(id) ON DELETE CASCADE
) ENGINE=InnoDB;
```
*   **Indexing Rationale:** An index on `order_id` is crucial for retrieving order contents during checkout summary display or receipt rendering.

#### 6. `payments` Table
```sql
CREATE TABLE payments (
    id BIGINT UNSIGNED NOT NULL,
    order_id BIGINT UNSIGNED NOT NULL,
    external_txn_id VARCHAR(255) NOT NULL,
    status VARCHAR(50) NOT NULL,
    amount DECIMAL(12, 2) NOT NULL,
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP,
    PRIMARY KEY (id),
    UNIQUE KEY uq_order_id (order_id),
    UNIQUE KEY uq_external_txn (external_txn_id)
) ENGINE=InnoDB;
```
*   **Indexing Rationale:** `uq_order_id` ensures a strict 1-to-1 relationship between orders and successful payments in our business logic (preventing duplicate checkouts). `uq_external_txn` tracks Stripe/Adyen gateway tokens, avoiding double processing of identical charges.

### Why 3NF Was Chosen
*   **Data Integrity:** During inventory adjustments and price modifications, 3NF ensures changes propagate instantly. If product metadata (like price) were denormalized into `order_items` during transactional validation, changes to inventory during stock-checks could yield synchronization anomalies.
*   **Write Performance:** Normalized schemas result in smaller rows and fewer indexes per table, minimizing write amplification during high-volume checkouts.
*   **Sharding Isolation:** By keeping tables clean, database sharding based on a single partitioning key (like `user_id`) remains clean, avoiding distributed table mutations.

---

## 5. Inventory and Order Workflows

Ensuring strict consistency for stock reservations under high concurrent traffic is the most critical component of the platform.

### Inventory Stock Reservation Workflow (Preventing Overselling)

To prevent overselling, we employ a **hybrid caching and database reservation system** with lock-free semantics at the cache layer and atomic row operations in MySQL.

```mermaid
sequenceDiagram
    autonumber
    actor Client
    participant API as API Gateway (Envoy)
    participant IS as Inventory Service (C++)
    participant Redis as Redis (Inventory Node)
    participant DB as MySQL (Inventory Shard)

    Client->>API: POST /v1/cart/reserve {product_id, qty}
    API->>IS: gRPC ReserveStockRequest
    Note over IS, Redis: Step 1: In-Memory Fast Check & Lock
    IS->>Redis: Execute Lua Script (product_id, qty, ttl)
    alt Redis Stock Available
        Redis-->>IS: Return Success & Reservation Token
        IS-->>Client: 200 OK (Reservation active for 15 minutes)
    else Redis Stock Insufficient
        Redis-->>IS: Return Out of Stock
        IS-->>Client: 422 Unprocessable Entity (Sold Out)
    end

    Note over IS, DB: Step 2: Async DB Persistence (Deferred Write)
    IS->>DB: UPDATE inventory SET quantity = quantity - qty WHERE product_id = X AND quantity >= qty
    alt DB Update Succeeds
        Note over DB: InnoDB row lock acquired & committed
    else DB Update Fails (Contention / Drift)
        DB-->>IS: Update failed (0 rows affected)
        IS->>Redis: Compensate (Increment stock back)
        IS-->>Client: 500 Internal Error (System busy)
    end
```

#### Race Condition & Overselling Mitigation Mechanics
1.  **Redis Lua Scripting (Atomic Isolation):** The Redis server processes requests in a single thread, guaranteeing atomic isolation of Lua scripts.
    ```lua
    -- KEYS[1] = Product Inventory Key ("inv:prod_987654321")
    -- ARGV[1] = Requested Quantity
    -- ARGV[2] = Reservation Expire TTL (900 seconds)
    local stock = tonumber(redis.call('get', KEYS[1]))
    if not stock or stock < tonumber(ARGV[1]) then
        return -1 -- Insufficient stock code
    else
        redis.call('decrby', KEYS[1], ARGV[1])
        -- Add to a temporary hash representing reservations
        redis.call('hset', 'res:'..KEYS[1], ARGV[2], ARGV[1]) 
        return 1 -- Success code
    end
    ```
2.  **Optimistic vs. Pessimistic Locking at Database Tier:** 
    Rather than executing a pessimistic `SELECT ... FOR UPDATE` (which serializes database reads and degrades DB throughput), we execute an atomic update statement with a comparison predicate:
    ```sql
    UPDATE inventory 
    SET quantity = quantity - 1 
    WHERE product_id = 987654321 
      AND quantity >= 1;
    ```
    This operation is atomic within InnoDB. If two transactions attempt to decrement stock simultaneously, the database serializes the physical writes on the row lock. The transaction that finds `quantity >= 1` false will return 0 rows affected, signaling to the application that stock was depleted. This completely bypasses the need for distributed locks (e.g. Redlock), which are prone to clock drift and network partition failures.

### Order Creation Lifecycle and Event-Driven Saga Pattern

We use the **Transactional Outbox Pattern** to coordinate changes between the Order Service and the Payment Service without distributed 2PC (Two-Phase Commit) transactions, which limit scalability.

```mermaid
sequenceDiagram
    autonumber
    participant OrderService as Order Service (C++)
    participant Outbox as Outbox DB Table
    participant Debezium as CDC / Outbox Reader
    participant Kafka as Kafka Broker
    participant PaymentService as Payment Service
    participant Inventory as Inventory Service

    OrderService->>Outbox: Write Order (Pending) & Outbox Event in same DB Transaction
    Note over OrderService, Outbox: Strong Consistency locally
    OrderService-->>OrderService: Commit Transaction
    Debezium->>Outbox: Tail Binlog (CDC)
    Debezium->>Kafka: Publish Event "order.created"
    Kafka->>PaymentService: Consume "order.created"
    
    rect rgb(240, 248, 255)
        Note over PaymentService: Attempt Charge
        PaymentService->>PaymentService: Call Stripe API
    end

    alt Payment Success
        PaymentService->>Kafka: Publish Event "payment.success"
        Kafka->>OrderService: Update order status to PAID
    else Payment Failed
        PaymentService->>Kafka: Publish Event "payment.failed"
        Kafka->>OrderService: Update order status to CANCELLED
        Kafka->>Inventory: Publish Event "inventory.release" (Revert stock)
    end
```

#### Detailed Outbox Worker & CDC Implementation
*   **Atomic Database Transaction:** The Order Service updates the order record and writes a message event to the `outbox` table in a single local database transaction:
    ```sql
    START TRANSACTION;
    INSERT INTO orders (id, user_id, status, total_amount, idempotency_key) VALUES (...);
    INSERT INTO outbox_events (id, aggregate_type, aggregate_id, event_type, payload) VALUES (...);
    COMMIT;
    ```
*   **CDC Capture:** A Change Data Capture (CDC) engine (e.g. Debezium) tails the MySQL transaction binlogs and pushes the event to Kafka. This guarantees **at-least-once delivery** to the Kafka broker without blocking the API response.
*   **Idempotency Key Verification:** If a retry storm occurs, the Payment and Order services enforce idempotency:
    1. Check if the payment transaction hash (`uq_external_txn`) or `idempotency_key` already exists in the database.
    2. If it exists, return the cached result of the previous execution immediately, preventing duplicate charges.

---

## 6. Load Balancing and Horizontal Scaling

To handle sudden spikes up to 10M DAU, the systems are stateless and dynamically scaled.

### Load Balancing Architecture
*   **Layer 4 (L4) Load Balancing:** Maglev or IPVS running on bare-metal commodity servers uses ECMP (Equal-Cost Multi-Path routing) to split traffic at the connection level (TCP) based on consistent hashing of 5-tuples (Source IP, Source Port, Dest IP, Dest Port, Protocol).
*   **Layer 7 (L7) Load Balancing:** Envoy proxy routes based on request paths:
    *   `/v1/products/*` -> Routed to Product Service.
    *   `/v1/orders/*` -> Routed to Order Service.
    *   Envoy also handles SSL/TLS termination, HTTP/2 to gRPC translation, and client rate-limiting via Token Bucket algorithms.

### Horizontal Scaling & Auto-Scaling Rules
*   **Stateless Services:** All services run in Kubernetes (EKS/GKE). No state (session data, caching, temp storage) is kept on local service disks.
*   **Horizontal Pod Autoscaler (HPA):** 
    *   Target metric: **CPU utilization > 65%** OR **Request Queue Depth > 500 outstanding requests/pod**.
    *   Cool-down period: 5 minutes scaling down (prevents thrashing), 30 seconds scaling up.
*   **Health Checks:**
    *   *Liveness Probe:* Validates that the C++ process is running (`/healthz/liveness`). If it fails, Kubernetes kills and restarts the container.
    *   *Readiness Probe:* Validates that downstream resources are reachable (`/healthz/readiness`). If the database connection pool is exhausted, the container is taken out of the load-balancer rotation, preventing traffic blackholes.

---

## 7. CDN and Redis Caching Strategy

Caching is strategically placed across the stack to minimize expensive DB lookups.

```
                  ┌──────────────────────────────────────────────┐
                  │                    CLIENT                    │
                  └──────────────────────┬───────────────────────┘
                                         │
                                   [ Edge Cache ]
                                         │ (Cache-Control TTL: 1 hr)
                                         ▼
                  ┌──────────────────────────────────────────────┐
                  │                 API GATEWAY                  │
                  └──────────────────────┬───────────────────────┘
                                         │ (Dynamic Check)
                                         ▼
                  ┌──────────────────────────────────────────────┐
                  │              C++ MICROSERVICES               │
                  └──────────────┬───────────────┬───────────────┘
                                 │               │
                            [ L1 Cache ]    [ L2 Cache ]
                            (In-Memory)     (Redis Cluster)
                                 │               │
                                 ▼               ▼
                  ┌──────────────────────────────────────────────┐
                  │                   DATABASE                   │
                  └──────────────────────────────────────────────┘
```

### 1. Static Asset & Product Detail CDN Caching
*   **Asset Caching:** Images, CSS, and JS files are stored in the CDN for 30 days. We use cache-busting filenames (e.g. `main.a8f9c1.css`).
*   **Product Catalog Caching:** Catalog pages are rendered using Next.js Incremental Static Regeneration (ISR) or cached at the Edge.
    *   `Cache-Control: public, max-age=60, s-maxage=3600, stale-while-revalidate=600`
    *   This tells edge nodes: keep content for 1 hour. If it's stale but within 10 minutes, serve the stale copy while requesting a background refresh.

### 2. Redis Caching Archetypes
*   **Product Metadata Cache (Cache-Aside Pattern):**
    1. Read request checks Redis.
    2. On hit, return data.
    3. On miss, read from the database, populate Redis, and return.
*   **Cache Warming:** For highly anticipated promotional events, the Top 10% most viewed products (identified by analytics) are pre-populated into Redis cache via cron jobs before the sale starts.
*   **TTL & Eviction Strategy:**
    *   Product catalog keys: TTL of 24 hours.
    *   Eviction Policy: `volatile-lru` (Least Recently Used with an expiration set).
    *   To prevent cache stampedes (Mutiple processes querying the DB simultaneously on cache expiration), we implement **Singleflight locking** in the C++ layer. If a key is missing, only one thread executes the database query; all other concurrent threads wait for the single database call to populate the cache.

### 3. Cache Consistency & Invalidation
*   We use the **Write-Through / Delete-on-Write** strategy.
*   When a merchant updates a product:
    1. DB is updated.
    2. The service invalidates (deletes) the corresponding Redis key.
    3. The next read experiences a cache miss and fetches the fresh DB state.
    4. To prevent stale reads during replica lag, reads that query the database after a cache miss are routed only to the Primary node (or we use consistent read routing).

---

## 8. Database Sharding and Replication

A single database instance cannot handle the throughput requirements of 10M DAU. We scale MySQL horizontally.

### Replication Architecture
*   **Topology:** 1 Primary (Writes) + 2 Replicas (Reads) per shard.
*   **Replication Type:** Semi-Synchronous Replication. The Primary waits for at least one replica to acknowledge receiving the binlog events before confirming the write commit. This prevents data loss during primary failover.

### Sharding Strategy
*   **Sharding Key:** `user_id`
*   **Why user_id?**
    *   *Colocation:* Orders, order items, and payment transactions for a single customer are colocated on the same physical database shard.
    *   *No Distributed Joins:* Queries like `SELECT * FROM orders WHERE user_id = ?` can be routed directly to a single shard without performing cross-shard queries.
*   **Shard Key Resolution:** Consistent Hashing.
    $$\text{Shard ID} = \text{Hash}(\text{user\_id}) \pmod{\text{Number of Shards}}$$
    We use consistent hashing (via Vitess proxy) to ease reshashing and partition migration when scaling the cluster from $N$ to $2N$ nodes.

```
                            [ Vitess / ProxySQL ]
                                     │
         ┌───────────────────────────┼───────────────────────────┐
         ▼                           ▼                           ▼
[ Shard 1 (user_id % 3 == 0) ] [ Shard 2 (user_id % 3 == 1) ] [ Shard 3 (user_id % 3 == 2) ]
  ├── Primary                    ├── Primary                    ├── Primary
  ├── Replica A (Read Only)      ├── Replica A (Read Only)      ├── Replica A (Read Only)
  └── Replica B (Read Only)      └── Replica B (Read Only)      └── Replica B (Read Only)
```

### Hot Partition Mitigation
*   **Merchant Hotspots:** If a viral product (e.g., a new smartphone launch) is released, it is not sharded by `merchant_id` or `product_id`. Because catalog storage is relatively small, we replicate the product catalog across **all** shards.
*   **Read Scale:** Replicas are scaled horizontally to handle read traffic.
*   **Write Splitting:** Inventory balances are decoupled from the core order processing and kept on a dedicated, non-user-sharded cluster sharded by `product_id`.

---

## 9. CAP Theorem Decisions

We design the platform components with distinct tradeoffs under the CAP (Consistency, Availability, Partition Tolerance) theorem, recognizing that network partitions are inevitable.

```
       ▲ Consistency (CP)
      / \
     /   \  [Inventory Service]
    /     \ [Order Service (Checkout)]
   /       \
  /_________\ Availability (AP)
[Product Catalog]
[Search / Recommendation]
```

### Subsystem Tradeoffs

| Subsystem | CAP Classification | Trade-off Justification | Failure Scenario & Mitigation |
| :--- | :---: | :--- | :--- |
| **Inventory Service** | **CP** | Under a partition, we choose **Consistency**. We must prevent double-booking. If the inventory server cannot reach the replica cluster consensus, it rejects stock reservation requests. | *Scenario:* Network partition isolates the primary DB.  <br>*Mitigation:* Service returns `503 Service Unavailable`. We sacrifice checkout availability for 1% of users to protect catalog trust. |
| **Order Service** | **CP** | During order processing, we prioritize **Consistency** to prevent duplicate payment authorizations or ordering products that don't exist. | *Scenario:* Loss of connection between Order Service and Shard database. <br>*Mitigation:* Gateway returns `409 Conflict` or retries internally. In-flight transactions are aborted or held in Envoy retry buffers. |
| **Product Catalog** | **AP** | We prioritize **Availability**. If the master product database goes offline, we serve cached product pages from the replicas or CDN. | *Scenario:* Regional database failure. <br>*Mitigation:* The user can still view the product page, even if the description or price is slightly stale (e.g. 5 minutes old). |
| **Search & Discovery** | **AP** | **Availability** is highly preferred. Search indexes (Elasticsearch) lag behind the primary store by seconds. | *Scenario:* Elasticsearch sync queue backlog. <br>*Mitigation:* Users see slightly stale search results. A new product may not immediately show up in search, but browsing continues unimpeded. |

---

## 10. Failure Scenarios and Recovery (Chaos Engineering)

To survive peak load, we design for structural resiliency.

### 1. Flash Sales & Inventory Spikes
*   **Queue-Based Throttling:** The API Gateway acts as a gatekeeper. If the request volume exceeds the target limit (e.g., 100k QPS), extra requests are placed into a Kafka queue. The gateway returns a `202 Accepted` status, and the user's client switches to polling mode, checking status via a lightweight endpoint (`/v1/orders/status/{id}`).
*   **Graceful Degradation:** During peak events, Envoy triggers a fallback rule to disable expensive personalization services (like "Recommended products for you") to free up database query capacity for checkout flows.

### 2. Duplicate Payments (Idempotency Failures)
*   If the connection between the API Gateway and the Client drops *after* the payment was successfully charged, the client retries.
*   **Recovery:** The payment gateway checks the unique index of the `payment.external_txn_id` and the `order.idempotency_key`. If the payment key is already stored, the server skips external processing and returns the success status of the previously executed payment.

### 3. Database Failover (Primary Crash)
*   We use **Orchestrator** combined with Consul. If a Primary MySQL node crashes:
    1. Orchestrator detects the primary node's failure using health check probes.
    2. It selects the replica with the most advanced replication binlog state.
    3. It promotes that replica to the new Primary.
    4. Consul updates the DNS entries for the database hostnames.
    5. The Envoy proxy reconnects to the new Primary without restarting C++ processes.

### 4. Cache Outage (Cache Stampede Prevention)
*   If a Redis node crashes, database querying would normally spike, leading to a cascading failure (database connection exhaustion).
*   **Recovery:** We place a **Circuit Breaker** (using the Hystrix/Resilience4j pattern implemented in C++) around the database query code block. If database query response latency exceeds 500 ms, the circuit opens, and we bypass the database, returning a fallback static response (or a cached CDN response).

### 5. Dead-Letter Queues (DLQ) & Retry Storms
*   **Exponential Backoff with Jitter:** All clients and internal services retrying failed HTTP/gRPC requests must add randomized delay to prevent retry storms:
    $$t_{\text{retry}} = \text{Base} \times 2^{\text{attempt}} + \text{Random Jitter}$$
*   **DLQ Routing:** If an order event fails processing in Kafka 5 times consecutively (e.g., due to schema incompatibility), the message is routed to an `order.dlq` topic. An automated monitoring alert notifies engineers, and the event payload is stored for manual reconciliation.

---

## 11. Latency and Throughput Targets

To achieve maximum performance, the critical path is written in high-performance C++ using asynchronous, lock-free patterns.

### Latency Budget Allocation

```
[ Client ] ──► [ CDN ] ──► [ API Gateway ] ──► [ C++ Microservice ] ──► [ Redis ] ──► [ DB ]
    │            │              │                     │                     │          │
  0 ms         2 ms           5 ms                  6 ms                  7 ms       15 ms
```

| Action | Target Latency ($P_{99}$) | Protocol / Technology | Optimization Implementation Details |
| :--- | :---: | :--- | :--- |
| **Cache Lookup** | $< 1.5 \text{ ms}$ | Redis Protocol / TCP | Pipelining requests, keeping active connection pools, local L1 memory caching. |
| **C++ Microservice Logic** | $< 0.5 \text{ ms}$ | In-Process memory | Pre-allocated memory pools (`std::pmr`), cache-line aligned data structures, lock-free ring buffers. |
| **API Gateway Routing** | $< 5.0 \text{ ms}$ | Envoy / HTTP/2 | Envoy proxy compiled with HTTP/2 and gRPC transport, caching routes in memory. |
| **Inventory Reservation** | $< 15.0 \text{ ms}$ | Redis Lua | Single-threaded Lua atomic transaction execution. |
| **Database Read** | $< 10.0 \text{ ms}$ | MySQL B-Tree query | Restricting queries to index lookups, tuning InnoDB buffer pool sizes to keep indices in memory. |
| **End-to-End Checkout** | $< 150.0 \text{ ms}$ | Asynchronous Workflow | Immediate inventory validation + Kafka publish. The client returns early (202 Accepted) before payment finishes. |

### C++ Level Micro-Optimizations for Performance-Critical Services
*   **Epoll/Kqueue Event Loops:** Services run on top of C++ asynchronous network frameworks (like `drogon` or raw `libevent`/`asio`) using non-blocking I/O multiplexing. This allows a single worker thread per CPU core to handle tens of thousands of concurrent open TCP connections.
*   **Memory Fragmentation Mitigation:** Standard heap allocators (`malloc`/`free`) suffer from mutex lock contention and memory fragmentation under sustained high-throughput workloads. We use **Arena Allocators** (`std::pmr::monotonic_buffer_resource`) to pre-allocate raw bytes on startup, allowing fast allocation/deallocation per request without invoking system-level locks.
*   **Zero-Copy Serialization:** Internal communication uses FlatBuffers or Protocol Buffers. We parse network buffers directly into in-memory structures without copying memory strings.

---

## 12. Bottlenecks and Future Improvements

Although robust, this architecture has engineering trade-offs that can scale further in the future:

### 1. Global Multi-Region Replication Latency
*   *Bottleneck:* If a customer in London places an order while the primary inventory database is in Virginia, speed-of-light propagation delays introduce $70+\text{ ms}$ latency overhead.
*   *Future Mitigation:* Transition to a **Multi-Primary Globally Distributed Database** (like CockroachDB or Google Spanner) for non-inventory transactional states, utilizing Paxos consensus across multi-continent replicas.

### 2. Saga Pattern Compensating Transaction Latency
*   *Bottleneck:* Eventual consistency of the payment processing workflow can cause orders to hang in a `PENDING_PAYMENT` state if Kafka event consumers lag, degrading customer experience.
*   *Future Mitigation:* Implement a low-latency orchestration state engine (using Temporal.io) to track workflow states and automate compensation timeouts.

### 3. Database Resharding Downtime
*   *Bottleneck:* Resharding a live MySQL cluster requires significant network bandwidth and can degrade database performance during partition splits.
*   *Future Mitigation:* Implement Vitess’s live migration feature (`VReplication`), which copies binlog updates to new shards in real-time, switching DNS routing with sub-second downtime once target shards are synchronized.
