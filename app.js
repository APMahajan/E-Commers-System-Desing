// app.js

// Global Simulator State (Synced with Backend)
const state = {
  // System Health States (synced from API)
  redisOnline: true,
  shard1PrimaryOnline: true,
  shard1FailoverActive: false,
  shard1Promoted: false,
  shard2Online: true,
  shard3Online: true,
  kafkaLagActive: false,
  circuitBreakerOpen: false,

  // Selected Product ID
  selectedProductId: 9876,
  productsList: [],

  // Traffic Config
  trafficQps: 100, // Reads
  activeUsers: 10000000,
  
  // Stock State (synced from API for the selected product)
  stockAvail: 80,
  stockReserved: 0,
  
  // Telemetry Metrics
  metrics: {
    qpsRead: 0,
    qpsWrite: 0,
    latencyP99: 8,
    cacheHitRate: 98.4,
    dbCpu: 12,
    orderCount: 14820,
    failedOrderCount: 142,
    revenue: 37049851.80,
    circuitBreakerTrips: 0
  },

  // Animation packets
  packets: [],
  kafkaQueueSize: 0
};

// Node Position Constants (Normalized %, will map to absolute canvas coordinates)
const NODES = {
  Client: { x: 0.08, y: 0.45, label: "Client Client", icon: "fa-laptop" },
  CDN: { x: 0.22, y: 0.45, label: "Edge CDN", icon: "fa-cloud" },
  LB: { x: 0.35, y: 0.45, label: "L4/L7 LB", icon: "fa-code-branch" },
  APIGateway: { x: 0.48, y: 0.45, label: "Envoy API Gateway", icon: "fa-shield-halved" },
  
  ProductService: { x: 0.65, y: 0.22, label: "Product C++", icon: "fa-gear" },
  InventoryService: { x: 0.65, y: 0.45, label: "Inventory C++", icon: "fa-gear" },
  OrderService: { x: 0.65, y: 0.65, label: "Order C++", icon: "fa-gear" },
  
  RedisL1: { x: 0.80, y: 0.15, label: "Redis L1 (Catalog)", icon: "fa-bolt" },
  RedisL2: { x: 0.80, y: 0.35, label: "Redis L2 (Inv Lua)", icon: "fa-bolt" },
  
  Shard1: { x: 0.90, y: 0.52, label: "MySQL Shard 1", icon: "fa-database" },
  Shard2: { x: 0.90, y: 0.68, label: "MySQL Shard 2", icon: "fa-database" },
  Shard3: { x: 0.90, y: 0.84, label: "MySQL Shard 3", icon: "fa-database" },
  
  Kafka: { x: 0.48, y: 0.80, label: "Kafka Message Broker", icon: "fa-envelope-open-text" },
  PaymentService: { x: 0.32, y: 0.80, label: "Payment Service", icon: "fa-credit-card" },
  Stripe: { x: 0.15, y: 0.80, label: "Stripe Gateway", icon: "fa-wallet" }
};

// Setup Canvas and Context
const canvas = document.getElementById("pipeline-canvas");
const ctx = canvas.getContext("2d");

function resizeCanvas() {
  const rect = canvas.parentElement.getBoundingClientRect();
  canvas.width = rect.width;
  canvas.height = rect.height;
}
resizeCanvas();
window.addEventListener("resize", resizeCanvas);

// Setup Charts
const throughputCtx = document.getElementById("throughput-chart").getContext("2d");
const latencyCtx = document.getElementById("latency-chart").getContext("2d");

const chartDataLength = 20;
const chartLabels = Array(chartDataLength).fill("");
const throughputReadData = Array(chartDataLength).fill(100);
const throughputWriteData = Array(chartDataLength).fill(0);
const latencyData = Array(chartDataLength).fill(8);

const throughputChart = new Chart(throughputCtx, {
  type: 'line',
  data: {
    labels: chartLabels,
    datasets: [
      {
        label: 'Read Operations (QPS)',
        data: throughputReadData,
        borderColor: '#06b6d4',
        backgroundColor: 'rgba(6, 182, 212, 0.05)',
        borderWidth: 2,
        tension: 0.3,
        fill: true
      },
      {
        label: 'Write Operations (QPS)',
        data: throughputWriteData,
        borderColor: '#10b981',
        backgroundColor: 'rgba(16, 185, 129, 0.05)',
        borderWidth: 2,
        tension: 0.3,
        fill: true
      }
    ]
  },
  options: {
    responsive: true,
    maintainAspectRatio: false,
    plugins: {
      legend: { labels: { color: '#64748b', font: { size: 10 } } }
    },
    scales: {
      x: { grid: { display: false }, ticks: { display: false } },
      y: { grid: { color: 'rgba(255,255,255,0.05)' }, ticks: { color: '#64748b', font: { size: 9 } } }
    }
  }
});

const latencyChart = new Chart(latencyCtx, {
  type: 'line',
  data: {
    labels: chartLabels,
    datasets: [{
      label: 'End-to-End Latency P99 (ms)',
      data: latencyData,
      borderColor: '#8b5cf6',
      backgroundColor: 'rgba(139, 92, 246, 0.05)',
      borderWidth: 2,
      tension: 0.3,
      fill: true
    }]
  },
  options: {
    responsive: true,
    maintainAspectRatio: false,
    plugins: {
      legend: { labels: { color: '#64748b', font: { size: 10 } } }
    },
    scales: {
      x: { grid: { display: false }, ticks: { display: false } },
      y: { grid: { color: 'rgba(255,255,255,0.05)' }, ticks: { color: '#64748b', font: { size: 9 } } }
    }
  }
});

// Helper: Murmur/FNV String Hash to Shard ID
function getShardId(userId) {
  let hash = 0;
  for (let i = 0; i < userId.length; i++) {
    hash = userId.charCodeAt(i) + ((hash << 5) - hash);
  }
  return (Math.abs(hash) % 3) + 1;
}

// Log Feed Utilities
const clientConsole = document.getElementById("client-console-body");
const eventConsole = document.getElementById("event-console-body");

function logClient(message, type = "muted") {
  const line = document.createElement("div");
  line.className = `log-line text-${type}`;
  line.innerText = `[${new Date().toLocaleTimeString()}] ${message}`;
  clientConsole.appendChild(line);
  clientConsole.scrollTop = clientConsole.scrollHeight;
}

function logEvent(message, type = "muted") {
  const line = document.createElement("div");
  line.className = `log-line text-${type}`;
  line.innerText = `[${new Date().toLocaleTimeString()}] ${message}`;
  eventConsole.appendChild(line);
  eventConsole.scrollTop = eventConsole.scrollHeight;
}

// Particle System / Request Simulation
class Packet {
  constructor(path, color, size, speed, callback = null) {
    this.path = path;
    this.color = color;
    this.size = size;
    this.speed = speed;
    this.callback = callback;
    
    this.currentNodeIndex = 0;
    this.x = 0;
    this.y = 0;
    this.progress = 0;
    
    this.initializePosition();
  }

  initializePosition() {
    const startNode = NODES[this.path[0]];
    this.x = startNode.x * canvas.width;
    this.y = startNode.y * canvas.height;
  }

  update() {
    if (this.currentNodeIndex >= this.path.length - 1) {
      if (this.callback) this.callback();
      return false;
    }

    const nextNodeIndex = this.currentNodeIndex + 1;
    const start = NODES[this.path[this.currentNodeIndex]];
    const end = NODES[this.path[nextNodeIndex]];

    const startX = start.x * canvas.width;
    const startY = start.y * canvas.height;
    const endX = end.x * canvas.width;
    const endY = end.y * canvas.height;

    const dx = endX - startX;
    const dy = endY - startY;
    const distance = Math.sqrt(dx * dx + dy * dy);

    this.progress += this.speed / distance;

    if (this.progress >= 1.0) {
      this.currentNodeIndex = nextNodeIndex;
      this.progress = 0;
    } else {
      this.x = startX + dx * this.progress;
      this.y = startY + dy * this.progress;
    }
    return true;
  }

  draw() {
    ctx.beginPath();
    ctx.arc(this.x, this.y, this.size, 0, Math.PI * 2);
    ctx.fillStyle = this.color;
    ctx.shadowBlur = 10;
    ctx.shadowColor = this.color;
    ctx.fill();
    ctx.shadowBlur = 0;
  }
}

// Generate Read/Browse Traffic
function spawnBrowseTraffic() {
  const bypassCache = !state.redisOnline;
  
  const path = ["Client", "CDN", "LB", "APIGateway", "ProductService"];
  if (state.circuitBreakerOpen) {
    state.packets.push(new Packet(["Client", "CDN", "Client"], "#ef4444", 3, 4.5));
    return;
  }
  
  if (bypassCache) {
    const targetShard = "Shard" + (Math.floor(Math.random() * 3) + 1);
    path.push(targetShard);
  } else {
    if (Math.random() < 0.90) {
      path.push("RedisL1");
    } else {
      path.push("RedisL1");
      const targetShard = "Shard" + (Math.floor(Math.random() * 3) + 1);
      path.push(targetShard);
    }
  }

  const returnPath = [...path].reverse();
  const fullPath = [...path, ...returnPath.slice(1)];
  
  state.packets.push(new Packet(fullPath, "#3b82f6", 2.5, 4));
}

let dbShardWriteStats = { Shard1: 0, Shard2: 0, Shard3: 0 };

// Real Backend Checkout Integration
async function executeCheckout(userId, paymentBehavior) {
  const idempotencyKey = "idemp_" + Math.random().toString(36).substr(2, 12);
  const shardId = getShardId(userId);
  const shardName = `Shard${shardId}`;

  // Start Animation packets
  const pathReserve = ["Client", "LB", "APIGateway", "InventoryService"];
  if (state.redisOnline) {
    pathReserve.push("RedisL2");
  } else {
    pathReserve.push(shardName);
  }
  
  state.packets.push(new Packet(pathReserve, "#10b981", 4, 4.0, async () => {
    const pathWrite = ["APIGateway", "OrderService", shardName];
    state.packets.push(new Packet(pathWrite, "#10b981", 3.5, 4.0, async () => {
      state.packets.push(new Packet([shardName, "Kafka"], "#8b5cf6", 4.0, 3.5, () => {
        state.packets.push(new Packet(["Kafka", "PaymentService", "Stripe"], "#8b5cf6", 3.5, 4.5));
      }));
    }));
  }));

  try {
    logClient(`POST /api/checkout - User: ${userId} Shard Routing: ${shardId}`, "blue");
    
    const response = await fetch('/api/checkout', {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({ 
        userId, 
        paymentBehavior, 
        idempotencyKey,
        productId: state.selectedProductId
      })
    });
    
    const data = await response.json();
    
    if (response.ok) {
      logClient(`HTTP ${response.status} Accepted - Order ID: ${data.order_id}`, "green");
      dbShardWriteStats[shardName]++;
    } else {
      logClient(`HTTP ${response.status} Error - ${data.error}`, "red");
      state.metrics.failedOrderCount++;
    }
  } catch (err) {
    logClient(`Network error contacting database API.`, "red");
  }
}

// UI Inventory Sync
function updateStockUI() {
  document.getElementById("display-stock-avail").innerText = state.stockAvail;
  document.getElementById("display-stock-reserved").innerText = state.stockReserved;
  
  // Set percentage out of 80 (or arbitrary max base)
  const pct = Math.min(100, (state.stockAvail / 80) * 100);
  const fill = document.getElementById("display-stock-fill");
  fill.style.width = `${pct}%`;
  
  if (pct > 50) {
    fill.className = "stock-fill";
  } else if (pct > 15) {
    fill.className = "stock-fill warning";
  } else {
    fill.className = "stock-fill danger";
  }
}

// Render Pipeline Graph
function drawSystemArchitecture() {
  ctx.clearRect(0, 0, canvas.width, canvas.height);
  ctx.lineWidth = 1.5;
  ctx.strokeStyle = "rgba(255, 255, 255, 0.04)";

  drawLink("Client", "CDN");
  drawLink("CDN", "LB");
  drawLink("LB", "APIGateway");
  drawLink("APIGateway", "ProductService");
  drawLink("APIGateway", "InventoryService");
  drawLink("APIGateway", "OrderService");
  
  drawLink("ProductService", "RedisL1");
  drawLink("ProductService", "Shard1");
  drawLink("ProductService", "Shard2");
  drawLink("ProductService", "Shard3");

  drawLink("InventoryService", "RedisL2");
  drawLink("InventoryService", "Shard1");
  drawLink("InventoryService", "Shard2");
  drawLink("InventoryService", "Shard3");

  drawLink("OrderService", "Shard1");
  drawLink("OrderService", "Shard2");
  drawLink("OrderService", "Shard3");

  drawLink("Shard1", "Kafka");
  drawLink("Shard2", "Kafka");
  drawLink("Shard3", "Kafka");
  drawLink("Kafka", "PaymentService");
  drawLink("PaymentService", "Stripe");
  drawLink("Kafka", "OrderService");
  drawLink("Kafka", "InventoryService");

  for (const [key, node] of Object.entries(NODES)) {
    const x = node.x * canvas.width;
    const y = node.y * canvas.height;
    const width = 110;
    const height = 45;
    const rX = x - width / 2;
    const rY = y - height / 2;

    let borderStyle = "rgba(255, 255, 255, 0.12)";
    let textStyle = "#f1f5f9";
    
    if (key === "RedisL1" || key === "RedisL2") {
      borderStyle = state.redisOnline ? "rgba(6, 182, 212, 0.4)" : "rgba(239, 68, 68, 0.5)";
    } else if (key === "Shard1") {
      if (state.shard1FailoverActive) {
        borderStyle = "rgba(245, 158, 11, 0.7)";
      } else {
        borderStyle = state.shard1PrimaryOnline ? "rgba(16, 185, 129, 0.4)" : "rgba(239, 68, 68, 0.5)";
      }
    } else if (key === "Shard2") {
      borderStyle = state.shard2Online ? "rgba(16, 185, 129, 0.4)" : "rgba(239, 68, 68, 0.5)";
    } else if (key === "Shard3") {
      borderStyle = state.shard3Online ? "rgba(16, 185, 129, 0.4)" : "rgba(239, 68, 68, 0.5)";
    } else if (key === "Kafka") {
      borderStyle = state.kafkaLagActive ? "rgba(245, 158, 11, 0.6)" : "rgba(139, 92, 246, 0.4)";
    } else if (key.endsWith("Service")) {
      borderStyle = state.circuitBreakerOpen ? "rgba(245, 158, 11, 0.6)" : "rgba(59, 130, 246, 0.3)";
    }

    ctx.beginPath();
    ctx.roundRect(rX, rY, width, height, 6);
    ctx.fillStyle = "rgba(11, 16, 30, 0.9)";
    ctx.fill();
    ctx.strokeStyle = borderStyle;
    ctx.lineWidth = 1.5;
    ctx.stroke();

    ctx.font = "bold 9px 'Outfit'";
    ctx.fillStyle = textStyle;
    ctx.textAlign = "center";
    ctx.fillText(node.label, x, y + 16);

    ctx.font = "14px 'Font Awesome 6 Free'";
    ctx.fillStyle = borderStyle;
    ctx.fillText(getIconChar(node.icon), x, y - 4);
  }
}

function drawLink(nodeA, nodeB) {
  const start = NODES[nodeA];
  const end = NODES[nodeB];
  ctx.beginPath();
  ctx.moveTo(start.x * canvas.width, start.y * canvas.height);
  ctx.lineTo(end.x * canvas.width, end.y * canvas.height);
  ctx.stroke();
}

function getIconChar(className) {
  const mapping = {
    "fa-laptop": "\uf109",
    "fa-cloud": "\uf0c2",
    "fa-code-branch": "\uf126",
    "fa-shield-halved": "\uf3ed",
    "fa-gear": "\uf013",
    "fa-bolt": "\uf0e7",
    "fa-database": "\uf1c0",
    "fa-envelope-open-text": "\uf658",
    "fa-credit-card": "\uf09d",
    "fa-wallet": "\uf555"
  };
  return mapping[className] || "\uf013";
}

function gameLoop() {
  drawSystemArchitecture();

  state.packets = state.packets.filter(packet => {
    const active = packet.update();
    if (active) packet.draw();
    return active;
  });

  const spawnProbability = state.trafficQps / 1000;
  if (Math.random() < spawnProbability) {
    spawnBrowseTraffic();
  }

  requestAnimationFrame(gameLoop);
}

// Fetch Catalog Products
async function loadProductsDropdown() {
  try {
    const res = await fetch('/api/products');
    const products = await res.json();
    state.productsList = products;
    
    const dropdown = document.getElementById("select-checkout-product");
    
    // Save previous selection if it still exists
    const prevVal = dropdown.value || String(state.selectedProductId);
    dropdown.innerHTML = "";
    
    products.forEach(p => {
      const option = document.createElement("option");
      option.value = p.id;
      option.innerText = `${p.name} ($${p.price.toFixed(2)})`;
      dropdown.appendChild(option);
    });

    if (products.some(p => String(p.id) === prevVal)) {
      dropdown.value = prevVal;
      state.selectedProductId = parseInt(prevVal);
    } else if (products.length > 0) {
      dropdown.value = products[0].id;
      state.selectedProductId = products[0].id;
    }
    
    updateDisplayProductDetails();
  } catch (err) {
    console.error("Failed loading catalog dropdown.", err);
  }
}

// Fetch Simulated Users from SQLite
async function loadUsersDropdown() {
  try {
    const res = await fetch('/api/users');
    const users = await res.json();
    const dropdown = document.getElementById("checkout-user-id");
    
    const prevVal = dropdown.value;
    dropdown.innerHTML = "";
    
    users.forEach(u => {
      const option = document.createElement("option");
      option.value = u.email;
      option.innerText = u.email;
      dropdown.appendChild(option);
    });

    if (users.some(u => u.email === prevVal)) {
      dropdown.value = prevVal;
    } else if (users.length > 0) {
      dropdown.value = users[0].email;
    }
  } catch (err) {
    console.error("Failed loading users dropdown.", err);
  }
}

function updateDisplayProductDetails() {
  const currentProduct = state.productsList.find(p => p.id === state.selectedProductId);
  if (currentProduct) {
    document.getElementById("display-product-name").innerText = currentProduct.name;
    document.getElementById("display-product-price").innerText = `$${currentProduct.price.toFixed(2)}`;
    document.getElementById("display-product-sku").innerText = `SKU: ${currentProduct.sku}`;
  }
}

// Fetch DB logs and state from Real API
async function syncDatabaseState() {
  try {
    // 1. Sync stocks and health for selected product
    const stateRes = await fetch(`/api/state?product_id=${state.selectedProductId}`);
    const dbState = await stateRes.json();
    
    state.stockAvail = dbState.stockAvail;
    state.stockReserved = dbState.stockReserved;
    
    // Sync chaos flags
    state.redisOnline = dbState.chaos.redisOnline;
    state.shard1PrimaryOnline = dbState.chaos.shard1PrimaryOnline;
    state.shard1FailoverActive = dbState.chaos.shard1FailoverActive;
    state.shard1Promoted = dbState.chaos.shard1Promoted;
    state.shard2Online = dbState.chaos.shard2Online;
    state.shard3Online = dbState.chaos.shard3Online;
    state.kafkaLagActive = dbState.chaos.kafkaLagActive;
    
    updateStockUI();
    updateChaosBadges();

    // 2. Fetch new database logs
    const logsRes = await fetch('/api/logs');
    const newLogs = await logsRes.json();
    newLogs.forEach(log => {
      logEvent(log.message, log.type);
      
      if (log.message.includes("marked order") && log.message.includes("as PAID")) {
        state.metrics.orderCount++;
        state.metrics.revenue += 2499.99;
      }
    });

  } catch (err) {
    console.error("Failed syncing state from Express backend:", err);
  }
}

function updateChaosBadges() {
  const badgeRedis = document.getElementById("badge-redis");
  badgeRedis.className = `badge ${state.redisOnline ? 'green' : 'red'}`;
  badgeRedis.innerText = state.redisOnline ? "ONLINE" : "CRASHED";
  document.getElementById("btn-chaos-redis").className = `btn btn-danger-outline ${state.redisOnline ? '' : 'active'}`;

  const badgeShard2 = document.getElementById("badge-shard2");
  badgeShard2.className = `badge ${state.shard2Online ? 'green' : 'red'}`;
  badgeShard2.innerText = state.shard2Online ? "ONLINE" : "OFFLINE";
  document.getElementById("btn-chaos-shard2").className = `btn btn-danger-outline ${state.shard2Online ? '' : 'active'}`;

  const badgeShard1 = document.getElementById("badge-shard1");
  if (state.shard1FailoverActive) {
    badgeShard1.className = "badge amber";
    badgeShard1.innerText = "FAILING OVER";
  } else {
    badgeShard1.className = `badge ${state.shard1PrimaryOnline ? 'green' : 'red'}`;
    badgeShard1.innerText = state.shard1PrimaryOnline ? "ONLINE" : "PRIMARY CRASHED";
  }
  document.getElementById("btn-chaos-failover").className = `btn btn-danger-outline ${state.shard1PrimaryOnline ? '' : 'active'}`;
  if (state.shard1Promoted) {
    document.getElementById("role-shard1").innerText = "REPLICA PROMOTE (PRIMARY)";
    document.getElementById("lag-shard1").innerText = "0.0s (Consistent)";
  }

  document.getElementById("btn-chaos-lag").className = `btn btn-danger-outline ${state.kafkaLagActive ? 'active' : ''}`;
}

// Telemetry Metric Evaluation Loop (1Hz)
function metricTick() {
  const activePods = Math.max(1, Math.min(24, Math.ceil(state.trafficQps / 800)));
  document.getElementById("k8s-pod-count").innerText = `${activePods} Pod${activePods > 1 ? 's' : ''}`;

  let baseLatency = 4.2;
  if (!state.redisOnline) baseLatency += 12;
  if (state.trafficQps > 40000) baseLatency += (state.trafficQps - 40000) / 4000;
  
  state.metrics.latencyP99 = Math.round(baseLatency * (1.1 + Math.random() * 0.15) * 1.5);
  
  let dbCpu = (state.trafficQps / 12000);
  if (!state.redisOnline) dbCpu *= 12;
  dbCpu += (dbShardWriteStats.Shard1 + dbShardWriteStats.Shard2 + dbShardWriteStats.Shard3) * 8;
  state.metrics.dbCpu = Math.round(Math.min(100, Math.max(2, dbCpu)));

  dbShardWriteStats = { Shard1: 0, Shard2: 0, Shard3: 0 };

  const cbStatus = document.getElementById("circuit-breaker-status");
  if (state.metrics.dbCpu > 88 && !state.circuitBreakerOpen) {
    state.circuitBreakerOpen = true;
    state.metrics.circuitBreakerTrips++;
    cbStatus.innerText = "OPEN (SHEDDING)";
    cbStatus.className = "value text-red";
    logEvent(`[Order Service] Circuit Breaker OPEN. Database CPU: ${state.metrics.dbCpu}%. Shedding traffic to safeguard SQLite.`, "red");
  } else if (state.metrics.dbCpu < 60 && state.circuitBreakerOpen) {
    state.circuitBreakerOpen = false;
    cbStatus.innerText = "CLOSED";
    cbStatus.className = "value text-green";
    logEvent(`[Order Service] Circuit Breaker CLOSED. Resuming standard query ingestion.`, "green");
  }

  document.getElementById("metric-cache-hit").innerText = state.redisOnline ? "98.4%" : "0.0% (OUTAGE)";
  document.getElementById("metric-redis-writes").innerText = `${state.redisOnline ? Math.round(state.trafficQps * 0.1) : 0}/s`;

  const globalDot = document.getElementById("global-status-dot");
  const globalText = document.getElementById("global-status-text");
  
  let offlineNodes = 0;
  if (!state.redisOnline) offlineNodes++;
  if (!state.shard1PrimaryOnline) offlineNodes++;
  if (!state.shard2Online) offlineNodes++;
  if (!state.shard3Online) offlineNodes++;

  if (offlineNodes === 0) {
    globalDot.className = "status-dot green";
    globalText.innerText = "SYSTEM HEALTH: OPERATIONAL";
  } else if (offlineNodes <= 2) {
    globalDot.className = "status-dot amber";
    globalText.innerText = "SYSTEM HEALTH: DEGRADED (REDUNDANCY ACTIVE)";
  } else {
    globalDot.className = "status-dot red";
    globalText.innerText = "SYSTEM HEALTH: CRITICAL OUTAGE";
  }

  const userVariation = Math.round((Math.random() - 0.5) * 1000);
  state.activeUsers += userVariation;
  document.getElementById("active-users-count").innerText = state.activeUsers.toLocaleString();

  throughputReadData.push(state.circuitBreakerOpen ? 0 : state.trafficQps);
  throughputWriteData.push(state.metrics.orderCount % 15);
  latencyData.push(state.metrics.latencyP99);

  throughputReadData.shift();
  throughputWriteData.shift();
  latencyData.shift();

  throughputChart.update();
  latencyChart.update();
  
  syncDatabaseState();
}

// Event Bindings
document.getElementById("btn-buy-bike").addEventListener("click", () => {
  const userId = document.getElementById("checkout-user-id").value || "user_guest";
  const behavior = document.getElementById("payment-behavior").value;
  executeCheckout(userId, behavior);
});

// Dropdown product switch
document.getElementById("select-checkout-product").addEventListener("change", (e) => {
  state.selectedProductId = parseInt(e.target.value);
  updateDisplayProductDetails();
  syncDatabaseState();
});

// Reset Database Stock
document.getElementById("btn-reset-db").addEventListener("click", async () => {
  try {
    const res = await fetch('/api/reset-stock', { method: 'POST' });
    if (res.ok) {
      logClient("Sent reset-stock command to SQLite API.", "blue");
      syncDatabaseState();
    }
  } catch (err) {
    logClient("Failed to reset database stock.", "red");
  }
});

// Add new catalog product form submit
document.getElementById("btn-add-product").addEventListener("click", async () => {
  const id = parseInt(document.getElementById("new-product-id").value);
  const sku = document.getElementById("new-product-sku").value;
  const name = document.getElementById("new-product-name").value;
  const price = parseFloat(document.getElementById("new-product-price").value);
  const stock = parseInt(document.getElementById("new-product-stock").value);

  if (isNaN(id) || !sku || !name || isNaN(price) || isNaN(stock)) {
    logClient("Form validation error: please verify fields are complete.", "red");
    return;
  }

  try {
    logClient(`POST /api/products - Saving new SKU ${sku} to database...`, "blue");
    const res = await fetch('/api/products', {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({ id, sku, name, price, stock })
    });

    if (res.ok) {
      logClient(`Product ${name} successfully written to database!`, "green");
      // Reload lists and dropdowns
      await loadProductsDropdown();
      // Switch selection to new product
      document.getElementById("select-checkout-product").value = id;
      state.selectedProductId = id;
      updateDisplayProductDetails();
      syncDatabaseState();
      
      // Auto-increment the input values for convenience
      document.getElementById("new-product-id").value = id + 1;
    } else {
      const data = await res.json();
      logClient(`Database Error: ${data.error}`, "red");
    }
  } catch (err) {
    logClient("API network failure during catalog insert.", "red");
  }
});

// Add new user form submit
document.getElementById("btn-add-user").addEventListener("click", async () => {
  const email = document.getElementById("new-user-email").value.trim();
  if (!email) {
    logClient("Please enter a valid email or user identifier.", "red");
    return;
  }
  try {
    logClient(`POST /api/users - Registering user ${email}...`, "blue");
    const res = await fetch('/api/users', {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({ email })
    });

    if (res.ok) {
      logClient(`User ${email} successfully created!`, "green");
      await loadUsersDropdown();
      document.getElementById("checkout-user-id").value = email;
      
      // Generate next suggested user ID
      const match = email.match(/^(.*?)(\d+)(@.*)?$/);
      if (match) {
        const prefix = match[1];
        const num = parseInt(match[2]) + 1;
        const suffix = match[3] || "";
        document.getElementById("new-user-email").value = `${prefix}${num}${suffix}`;
      } else {
        document.getElementById("new-user-email").value = `customer_${Math.floor(100 + Math.random() * 900)}@example.com`;
      }
    } else {
      const data = await res.json();
      logClient(`Database Error: ${data.error}`, "red");
    }
  } catch (err) {
    logClient("API network failure during user creation.", "red");
  }
});

const slider = document.getElementById("traffic-slider");
slider.addEventListener("input", (e) => {
  state.trafficQps = parseInt(e.target.value);
  document.getElementById("traffic-val").innerText = `${state.trafficQps.toLocaleString()} QPS`;
});

// Chaos Button REST Triggers
document.getElementById("btn-chaos-redis").addEventListener("click", () => triggerChaosAPI('redis'));
document.getElementById("btn-chaos-shard2").addEventListener("click", () => triggerChaosAPI('shard2'));
document.getElementById("btn-chaos-failover").addEventListener("click", () => triggerChaosAPI('shard1Primary'));
document.getElementById("btn-chaos-lag").addEventListener("click", () => triggerChaosAPI('kafka'));

async function triggerChaosAPI(node) {
  try {
    const res = await fetch('/api/chaos/toggle', {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({ node })
    });
    syncDatabaseState();
  } catch (err) {
    console.error("Failed to inject chaos event.", err);
  }
}

// Initialization
async function initializeApp() {
  await loadProductsDropdown();
  await loadUsersDropdown();
  gameLoop();
  setInterval(metricTick, 1000);
}
initializeApp();
