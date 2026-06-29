# Elite E-Commerce Distributed System Simulator & Sandbox
An interactive distributed systems sandbox and visual simulator built to bridge the gap between theoretical system design and real-world implementation. This project models a high-scale e-commerce checkout pipeline executing sharded databases, atomic caching, Saga-orchestrated payment compensations, and automated chaos engineering failovers.
---
## 🚀 Purpose of the Project
This repository is designed as a portfolio showcase and study tool for **Senior Backend & Distributed Systems Engineering** interviews. Instead of studying system design as abstract blocks on a whiteboard, this codebase lets you inspect, run, and inject failures into live implementation patterns.
---

# Live Website = https://elite-e-commerce-system-design.onrender.com

## 🛠️ System Architecture 
<img width="898" height="1510" alt="download" src="https://github.com/user-attachments/assets/0a509312-a323-43c9-acb8-479d1cad5549" />
#Architecture

       [ USER / CLIENT ]
               │
               ▼
      [ ENVOY API GATEWAY ]
               │
      ┌────────┼────────┐
      │        │        │
      ▼        ▼        
    
      ▼        ▼        ▼
   [Redis]  [Redis]  [MySQL DB Shards (1, 2, or 3)]
    (L1)     (L2)       │
                        ▼ (CDC Event Pipeline)
                     [Kafka Broker]
                        │
                        ▼
                     [Payment Worker] ──► [Stripe Gateway]





## 💎 Key System Design Concepts Demonstrated


### 1. Database Sharding & Consistent Hashing
*   Orders and checkout sessions are routed dynamically based on a consistent hashing function (`hash % 3 + 1`). This routes queries to specific database shards (Shard 1, 2, or 3) using the User ID, preventing database hot-spotting.
### 2. ACID Transaction Boundaries
*   Every checkout triggers database transactions (`BEGIN TRANSACTION` -> check stock -> decrement quantity -> insert order -> `COMMIT`). Write conflicts and out-of-stock scenarios automatically rollback the transaction state.
### 3. Saga Choreography & Compensating Transactions
*   Checkout is asynchronous (`HTTP 202 Accepted`). A Debezium-style CDC logs listener detects MySQL commits and pushes events to a Kafka topic. 
*   If the payment fails (Stripe card decline or timeout), the system initiates a **Saga Compensating Transaction**, returning the reserved stock and marking the database order status as `CANCELLED`.
### 4. Redis Lua Script Atomicity
*   Caches stock numbers. During high-traffic checkouts, an atomic Lua script pre-checks and decrements stock in Redis to prevent database queries. If Redis goes offline, the system falls back to direct database row locks.
### 5. Resiliency & Chaos Engineering
*   **Circuit Breakers:** Dynamically monitors database CPU. If CPU exceeds 88% due to cache outages, the circuit breaker opens, shedding read traffic to protect database writes.
*   **Active Shard Partitioning:** Inject database outages to observe Saga compensating rollbacks.
*   **Automatic Replica Promotion:** Crashing Shard 1 Primary triggers an orchestration watcher that promotes a replica node to primary in 3.0 seconds with zero data loss.
---
## ⚡ Quickstart
This application is built with a hybrid database layer. You can run it locally using zero-dependency SQLite/in-memory mocks, or run it with real MySQL and Redis instances inside Docker.
### Option A: Local Run (SQLite + In-Memory Caches)
Ideal for quick local testing and offline running without Docker.
1.  **Install dependencies:**
    ```bash
    npm install
    ```
2.  **Start the dev server:**
    ```bash
    npm run dev
    ```
3.  Open **[http://localhost:8080](http://localhost:8080)** in your browser.
---
### Option B: Containerized Run (Real MySQL + Real Redis)
Ideal for testing real database migrations, container networking, and real Redis Lua script executions.
1.  **Launch the containerized stack:**
    ```bash
    docker-compose up --build
    ```
2.  Open **[http://localhost:8080](http://localhost:8080)** in your browser.
3.  To inspect MySQL tables directly, you can connect your database viewer to port `3306` (Credentials: Host: `localhost`, User: `root`, Password: `secret`, Database: `system_design_db`).
---
## 📂 Directory Layout
*   `backend/server.js` - Hybrid database/cache connection adapter, API routes, and Saga workers.
*   `app.js` - Telemetry, Canvas visualization thread, and Chart.js graphics.
*   `index.html` - Premium glassmorphic system design sandbox layout.
*   `elite_ecommerce_system_design.md` - Complete whiteboard system design spec to study for interviews.
