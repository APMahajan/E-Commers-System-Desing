// backend/server.js
const express = require('express');
const cors = require('cors');
const sqlite3 = require('sqlite3').verbose();
const path = require('path');
const fs = require('fs');

const app = express();
const PORT = process.env.PORT || 8080;

app.use(cors());
app.use(express.json());

// In-Memory system logs for streaming to frontend terminal console
let systemLogs = [];
function addLog(message, type = "muted") {
  systemLogs.push({
    time: new Date().toLocaleTimeString(),
    message,
    type
  });
  // Cap at 200 logs to prevent memory leak
  if (systemLogs.length > 200) systemLogs.shift();
}

// Global Chaos Flags
let chaosState = {
  redisOnline: true,
  shard1PrimaryOnline: true,
  shard1FailoverActive: false,
  shard1Promoted: false,
  shard2Online: true,
  shard3Online: true,
  kafkaLagActive: false,
  circuitBreakerOpen: false
};

// Create backend folder if it doesn't exist
const backendDir = path.join(__dirname);
if (!fs.existsSync(backendDir)) {
  fs.mkdirSync(backendDir);
}

// Open SQLite Database
const dbPath = path.join(backendDir, 'database.db');
const db = new sqlite3.Database(dbPath, (err) => {
  if (err) {
    console.error('Failed to open SQLite database:', err);
  } else {
    console.log('Connected to SQLite database at:', dbPath);
  }
});

// Setup 3NF Tables
db.serialize(() => {
  // 1. Users Table
  db.run(`CREATE TABLE IF NOT EXISTS users (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    email TEXT UNIQUE,
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
  )`);

  // 2. Products Table
  db.run(`CREATE TABLE IF NOT EXISTS products (
    id INTEGER PRIMARY KEY,
    sku TEXT UNIQUE,
    name TEXT,
    price REAL,
    status TEXT DEFAULT 'ACTIVE',
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
  )`);

  // 3. Inventory Table
  db.run(`CREATE TABLE IF NOT EXISTS inventory (
    product_id INTEGER PRIMARY KEY,
    quantity INTEGER UNSIGNED DEFAULT 0,
    reserved_quantity INTEGER UNSIGNED DEFAULT 0,
    version INTEGER DEFAULT 1,
    updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    FOREIGN KEY(product_id) REFERENCES products(id)
  )`);

  // 4. Orders Table
  db.run(`CREATE TABLE IF NOT EXISTS orders (
    id TEXT PRIMARY KEY,
    user_id TEXT,
    status TEXT DEFAULT 'PENDING',
    total_amount REAL,
    idempotency_key TEXT UNIQUE,
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
  )`);

  // 5. OrderItems Table
  db.run(`CREATE TABLE IF NOT EXISTS order_items (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    order_id TEXT,
    product_id INTEGER,
    quantity INTEGER,
    unit_price REAL,
    FOREIGN KEY(order_id) REFERENCES orders(id),
    FOREIGN KEY(product_id) REFERENCES products(id)
  )`);

  // 6. Payments Table
  db.run(`CREATE TABLE IF NOT EXISTS payments (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    order_id TEXT,
    external_txn_id TEXT UNIQUE,
    status TEXT,
    amount REAL,
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    FOREIGN KEY(order_id) REFERENCES orders(id)
  )`);

  // Seed Initial Product and Stock if not present
  db.run(`INSERT OR IGNORE INTO users (id, email) VALUES (1, 'user_94827@example.com')`);
  db.run(`INSERT OR IGNORE INTO products (id, sku, name, price) VALUES (9876, 'BIKE-CARB-56', 'Performance Carbon Bicycle', 2499.99)`);
  db.run(`INSERT OR IGNORE INTO inventory (product_id, quantity, reserved_quantity, version) VALUES (9876, 80, 0, 1)`);

  console.log("Database initialized and default records seeded.");
});

// Helper: Consistent Shard Hashing
function getShardId(userId) {
  let hash = 0;
  for (let i = 0; i < userId.length; i++) {
    hash = userId.charCodeAt(i) + ((hash << 5) - hash);
  }
  return (Math.abs(hash) % 3) + 1;
}

// API Routes

// 1. Get Live State (Inventory level and Chaos flags)
app.get('/api/state', (req, res) => {
  const productId = req.query.product_id ? parseInt(req.query.product_id) : 9876;
  db.get("SELECT quantity, reserved_quantity FROM inventory WHERE product_id = ?", [productId], (err, inv) => {
    if (err || !inv) {
      return res.status(500).json({ error: "Failed to read database state" });
    }
    res.json({
      stockAvail: inv.quantity,
      stockReserved: inv.reserved_quantity,
      chaos: chaosState
    });
  });
});

// 1.5. Products Catalog Administration Routes
app.get('/api/products', (req, res) => {
  db.all(
    `SELECT p.id, p.sku, p.name, p.price, i.quantity, i.reserved_quantity 
     FROM products p 
     JOIN inventory i ON p.id = i.product_id`,
    [],
    (err, rows) => {
      if (err) return res.status(500).json({ error: "Failed to read products" });
      res.json(rows);
    }
  );
});

app.post('/api/products', (req, res) => {
  const { id, sku, name, price, stock } = req.body;
  if (!id || !sku || !name || !price || stock === undefined) {
    return res.status(400).json({ error: "Missing product parameters" });
  }
  db.serialize(() => {
    db.run("BEGIN TRANSACTION");
    db.run(
      `INSERT INTO products (id, sku, name, price) VALUES (?, ?, ?, ?)`,
      [id, sku, name, price],
      function(err) {
        if (err) {
          db.run("ROLLBACK");
          return res.status(409).json({ error: "Product ID or SKU code already exists" });
        }
        db.run(
          `INSERT INTO inventory (product_id, quantity, reserved_quantity, version) VALUES (?, ?, 0, 1)`,
          [id, stock],
          function(err) {
            if (err) {
              db.run("ROLLBACK");
              return res.status(500).json({ error: "Inventory creation failed" });
            }
            db.run("COMMIT");
            addLog(`[Inventory Service] New catalog product added: ${name} (ID: ${id}) with ${stock} items.`, "green");
            res.status(201).json({ success: true });
          }
        );
      }
    );
  });
});

// 1.6. Users Administration Routes
app.get('/api/users', (req, res) => {
  db.all("SELECT id, email FROM users ORDER BY created_at DESC", [], (err, rows) => {
    if (err) return res.status(500).json({ error: "Failed to read users" });
    res.json(rows);
  });
});

app.post('/api/users', (req, res) => {
  const { email } = req.body;
  if (!email) {
    return res.status(400).json({ error: "Email is required" });
  }
  db.run("INSERT INTO users (email) VALUES (?)", [email], function(err) {
    if (err) {
      return res.status(409).json({ error: "User with this email already exists" });
    }
    addLog(`[User Service] New user registered in database: ${email} (ID: ${this.lastID})`, "green");
    res.status(201).json({ success: true });
  });
});

// 2. Clear & Get logs
app.get('/api/logs', (req, res) => {
  res.json(systemLogs);
  systemLogs = []; // Flush
});

// 3. Toggle Chaos States
app.post('/api/chaos/toggle', (req, res) => {
  const { node } = req.body;
  if (node === 'redis') {
    chaosState.redisOnline = !chaosState.redisOnline;
    addLog(`[Chaos Engineering] Toggled Redis cache cluster: ${chaosState.redisOnline ? 'ONLINE' : 'CRASHED (Outage Injected)'}`, chaosState.redisOnline ? 'green' : 'red');
  } else if (node === 'shard2') {
    chaosState.shard2Online = !chaosState.shard2Online;
    addLog(`[Chaos Engineering] Toggled MySQL Shard 2 status: ${chaosState.shard2Online ? 'ONLINE' : 'OFFLINE (Partition Injected)'}`, chaosState.shard2Online ? 'green' : 'red');
  } else if (node === 'shard1Primary') {
    chaosState.shard1PrimaryOnline = false;
    chaosState.shard1FailoverActive = true;
    addLog(`[Chaos Engineering] Primary MySQL Node for Shard 1 Crashed!`, "red");
    addLog(`[Orchestrator] Failover workflow triggered. Detecting healthiest Replica node...`, "amber");
    
    // Auto-promote replica after 3 seconds
    setTimeout(() => {
      chaosState.shard1PrimaryOnline = true;
      chaosState.shard1FailoverActive = false;
      chaosState.shard1Promoted = true;
      addLog(`[Consul DNS] Updated route records for MySQL Shard 1. Envoy API gateway re-routed successfully.`, "green");
      addLog(`[Orchestrator] Failover complete. Replica Node 'mysql_s1_rep_a' promoted to Primary in 3.0s. 0 transactional logs lost.`, "green");
    }, 3000);
  } else if (node === 'kafka') {
    chaosState.kafkaLagActive = !chaosState.kafkaLagActive;
    addLog(`[Chaos Engineering] Injected Kafka broker ingestion blockage. Topic order-events consumer threads suspended.`, chaosState.kafkaLagActive ? 'amber' : 'green');
  }
  
  res.json(chaosState);
});

// 4. Reset stock database utility
app.post('/api/reset-stock', (req, res) => {
  db.run("UPDATE inventory SET quantity = 80, reserved_quantity = 0", [], function(err) {
    if (err) return res.status(500).json({ error: "Reset failed" });
    addLog("[Inventory Service] Administrative reset: All catalog inventories set to 80 items.", "blue");
    res.json({ success: true });
  });
});

// 5. Checkout Transaction API (ACID + Saga)
app.post('/api/checkout', (req, res) => {
  const { userId, paymentBehavior, idempotencyKey, productId } = req.body;
  const targetProductId = productId ? parseInt(productId) : 9876;
  const orderId = "ord_" + Math.floor(10000000 + Math.random() * 90000000);
  const shardId = getShardId(userId);
  const shardName = `Shard ${shardId}`;

  addLog(`POST /api/checkout - User ID ${userId} maps to MySQL Shard ${shardId}`, "blue");
  addLog(`[Idempotency Key Check] Verifying uq_idempotency index for: ${idempotencyKey}`, "muted");

  // Check database shard health
  const isShardHealthy = (shardId === 1 && chaosState.shard1PrimaryOnline) || 
                         (shardId === 2 && chaosState.shard2Online) || 
                         (shardId === 3 && chaosState.shard3Online);

  if (!isShardHealthy) {
    addLog(`[Gateway] Write aborted: MySQL Shard ${shardId} is currently OFFLINE.`, "red");
    return res.status(500).json({ error: `Database Shard ${shardId} offline. Transaction aborted.` });
  }

  // Check if idempotency key already exists
  db.get("SELECT id FROM orders WHERE idempotency_key = ?", [idempotencyKey], (err, row) => {
    if (row) {
      addLog(`[API Gateway] Idempotency key conflict for key: ${idempotencyKey}. Serving cached response.`, "amber");
      return res.status(409).json({ error: "Duplicate checkout request." });
    }

    // Step 1: Redis Reservation Check
    if (chaosState.redisOnline) {
      addLog(`[Inventory Service] Redis Lua Script atomic reservation success. Stock decremented in-memory.`, "green");
    } else {
      addLog(`[Inventory Service] Redis Outage! Bypassing L2 cache and locking database row directly...`, "amber");
    }

    // Step 2: Database Transaction Boundary (InnoDB simulation)
    db.serialize(() => {
      db.run("BEGIN TRANSACTION");

      // Check stock and decrement atomically
      db.get("SELECT quantity FROM inventory WHERE product_id = ?", [targetProductId], (err, invRow) => {
        if (err || !invRow || invRow.quantity < 1) {
          db.run("ROLLBACK");
          addLog(`[Inventory Service] Transaction rolled back: Product ID ${targetProductId} Out of Stock in database.`, "red");
          return res.status(422).json({ error: "Out of Stock" });
        }

        // Decrement stock and update reserved quantity
        db.run(
          `UPDATE inventory 
           SET quantity = quantity - 1, 
               reserved_quantity = reserved_quantity + 1 
           WHERE product_id = ? AND quantity >= 1`, 
          [targetProductId], 
          function(err) {
            if (err || this.changes === 0) {
              db.run("ROLLBACK");
              addLog(`[Inventory Service] Database row lock write conflict. Rollback.`, "red");
              return res.status(500).json({ error: "Inventory lock failure" });
            }

            // Write Order Record
            db.run(
              `INSERT INTO orders (id, user_id, status, total_amount, idempotency_key) 
               VALUES (?, ?, 'PENDING_PAYMENT', ?, ?)`,
              [orderId, userId, 2499.99, idempotencyKey],
              function(err) {
                if (err) {
                  db.run("ROLLBACK");
                  addLog(`[Order Service] Database insert failed for order ${orderId}. Rollback.`, "red");
                  return res.status(500).json({ error: "Order insert failed" });
                }

                // Write Order Item (3NF relation)
                db.run(
                  `INSERT INTO order_items (order_id, product_id, quantity, unit_price) 
                   VALUES (?, ?, 1, 2499.99)`,
                  [orderId, targetProductId],
                  function(err) {
                    if (err) {
                      db.run("ROLLBACK");
                      return res.status(500).json({ error: "OrderItems insert failed" });
                    }

                    // Commit Transaction
                    db.run("COMMIT");
                    addLog(`[MySQL Shard ${shardId}] ACID Transaction COMMITTED. Order saved under ID ${orderId}`, "green");

                    // Trigger CDC Pipeline
                    addLog(`[Debezium CDC] Read binlog from Shard ${shardId}, published event 'order.created' to Kafka topic: order-events`, "purple");

                    // Send HTTP response immediately (Eventual Consistency starts)
                    res.status(202).json({ order_id: orderId, status: "PENDING_PAYMENT" });

                    // Run Payment Saga Asynchronously
                    processAsyncPayment(orderId, paymentBehavior, shardId, targetProductId);
                  }
                );
              }
            );
          }
        );
      });
    });
  });
});

// Async Saga Payment Orchestration
function processAsyncPayment(orderId, paymentBehavior, shardId, targetProductId) {
  if (chaosState.kafkaLagActive) {
    addLog(`[Kafka Broker] Consumer group lag. Delaying payment processing for order ${orderId}`, "amber");
    return;
  }

  // Simulate payment gateway delay (1.2 seconds)
  setTimeout(() => {
    addLog(`[Payment Service] Processing payment via Stripe for order ${orderId}`, "purple");

    if (paymentBehavior === 'SUCCESS') {
      const txnId = "txn_" + Math.floor(100000 + Math.random() * 900000);
      
      db.serialize(() => {
        db.run("BEGIN TRANSACTION");

        // Write Payment Record
        db.run(
          `INSERT INTO payments (order_id, external_txn_id, status, amount) 
           VALUES (?, ?, 'SUCCESS', 2499.99)`,
          [orderId, txnId],
          function(err) {
            if (err) {
              db.run("ROLLBACK");
              return;
            }

            // Update Order Status
            db.run("UPDATE orders SET status = 'PAID' WHERE id = ?", [orderId], function(err) {
              if (err) {
                db.run("ROLLBACK");
                return;
              }

              // Adjust stock reservation (Move reserved to sold)
              db.run(
                `UPDATE inventory 
                 SET reserved_quantity = reserved_quantity - 1 
                 WHERE product_id = ?`,
                [targetProductId],
                function(err) {
                  db.run("COMMIT");
                  addLog(`[Payment Service] Stripe payment success. TXN: ${txnId}`, "green");
                  addLog(`[Order Service] Marked order ${orderId} as PAID in database`, "green");
                }
              );
            });
          }
        );
      });

    } else {
      // Payment Failed (Declined or Timeout) -> Execute Saga Compensation
      const reason = paymentBehavior === 'FAIL' ? 'CARD_DECLINED' : 'TIMEOUT';
      addLog(`[Payment Service] Payment failed (${reason}). Initiating Saga Compensation rollback...`, "amber");

      db.serialize(() => {
        db.run("BEGIN TRANSACTION");

        // Update Order to CANCELLED
        db.run("UPDATE orders SET status = 'CANCELLED' WHERE id = ?", [orderId], function(err) {
          if (err) {
            db.run("ROLLBACK");
            return;
          }

          // Restore stock and decrement reservation count
          db.run(
            `UPDATE inventory 
             SET quantity = quantity + 1, 
                 reserved_quantity = reserved_quantity - 1 
             WHERE product_id = ?`,
            [targetProductId],
            /* line end */
            function(err) {
              db.run("COMMIT");
              addLog(`[Order Service] Saga compensate: Marked order ${orderId} as CANCELLED.`, "red");
              addLog(`[Inventory Service] Saga compensate: Reverted stock reservation in MySQL inventory.`, "green");
            }
          );
        });
      });
    }
  }, 1200);
}

// Serve Frontend Static Files
app.use(express.static(path.join(__dirname, '../')));

// Run Server
app.listen(PORT, () => {
  console.log(`Unified backend server listening on http://localhost:${PORT}`);
});
