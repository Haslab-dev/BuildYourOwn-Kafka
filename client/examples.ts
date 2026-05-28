import { KafkaClient } from "./kafka";

// ============================================================================
// Premium Console Aesthetics & Colors
// ============================================================================
const colors = {
  reset: "\x1b[0m",
  bright: "\x1b[1m",
  dim: "\x1b[2m",
  green: "\x1b[32m",
  yellow: "\x1b[33m",
  blue: "\x1b[34m",
  magenta: "\x1b[35m",
  cyan: "\x1b[36m",
  red: "\x1b[31m",
};

function printHeader(title: string) {
  console.log(`\n${colors.bright}${colors.cyan}================================================================================${colors.reset}`);
  console.log(`${colors.bright}${colors.magenta} 🚀 ${title}${colors.reset}`);
  console.log(`${colors.bright}${colors.cyan}================================================================================${colors.reset}`);
}

function printStep(num: number, desc: string) {
  console.log(`\n${colors.bright}${colors.blue}👉 Step ${num}: ${desc}${colors.reset}`);
}

// ============================================================================
// Enterprise Design Pattern: Event Envelope Standard
// ============================================================================
export interface EventEnvelope<T> {
  eventId: string;
  eventType: string;
  timestamp: number;
  correlationId: string;
  sender: string;
  payload: T;
}

function createEventEnvelope<T>(
  eventType: string,
  correlationId: string,
  sender: string,
  payload: T
): EventEnvelope<T> {
  return {
    eventId: `evt_${Math.random().toString(36).substring(2, 11)}_${Date.now()}`,
    eventType,
    timestamp: Date.now(),
    correlationId,
    sender,
    payload,
  };
}

// ============================================================================
// Enterprise Design Pattern: Defensive Parsing & Poison Pill Mitigation
// ============================================================================
function safeDeserialize<T>(
  rawMessage: string,
  schemaName: string,
  expectedType: string,
  validator: (data: any) => data is T
): EventEnvelope<T> | null {
  try {
    const obj = JSON.parse(rawMessage);

    // 1. Validate envelope metadata structure
    if (
      typeof obj !== "object" ||
      obj === null ||
      typeof obj.eventId !== "string" ||
      typeof obj.eventType !== "string" ||
      typeof obj.timestamp !== "number" ||
      typeof obj.correlationId !== "string" ||
      typeof obj.sender !== "string" ||
      obj.payload === undefined
    ) {
      // Quietly ignore structural mismatch if it doesn't look like our custom envelopes
      return null;
    }

    // 2. Filter by expected eventType (routing pattern)
    if (obj.eventType !== expectedType) {
      // Quietly ignore other event types sharing the same topic
      return null;
    }

    // 3. Validate payload structure using the custom validator
    if (!validator(obj.payload)) {
      console.warn(`${colors.yellow}  ⚠️  [Defensive Parser] Skipped payload matching failure for schema '${schemaName}':${colors.reset}`, JSON.stringify(obj.payload));
      return null;
    }

    return obj as EventEnvelope<T>;
  } catch (error: any) {
    // If it's pure garbage, log it once and continue
    console.warn(`${colors.red}  ❌ [Defensive Parser] Poison Pill Encountered! Failed to parse message value: ${error.message}${colors.reset}`);
    return null;
  }
}

// ============================================================================
// Helper: Get Topic High-Water Mark (to isolate test runs cleanly)
// ============================================================================
async function getTopicHighWatermark(client: KafkaClient, topic: string): Promise<bigint> {
  try {
    const messages = await client.fetch(topic, 0, 0n);
    if (messages.length === 0) return 0n;
    let maxOffset = 0n;
    for (const msg of messages) {
      if (msg.offset > maxOffset) {
        maxOffset = msg.offset;
      }
    }
    return maxOffset + 1n;
  } catch (e) {
    return 0n;
  }
}

// ============================================================================
// Simulated Continuous Consumer Polling Loop (Manual Offset Management)
// ============================================================================
async function runConsumerPoll<T>(
  client: KafkaClient,
  topic: string,
  schemaName: string,
  expectedType: string,
  validator: (data: any) => data is T,
  startOffset: bigint,
  maxIterations: number,
  handler: (event: EventEnvelope<T>, offset: bigint) => Promise<void>
): Promise<bigint> {
  let currentOffset = startOffset;
  let iterations = 0;

  while (iterations < maxIterations) {
    const messages = await client.fetch(topic, 0, currentOffset);
    if (messages.length === 0) {
      break;
    }

    for (const msg of messages) {
      // Safely increment offset to the next logical message
      currentOffset = msg.offset + 1n;

      const envelope = safeDeserialize(msg.value, schemaName, expectedType, validator);
      if (envelope) {
        await handler(envelope, msg.offset);
      }
    }
    iterations++;
  }
  return currentOffset;
}

// Shared topic name due to DIY broker constraints
const SHARED_TOPIC = "test-topic";

// ============================================================================
// 1. E-Commerce Order Saga Workflow (Orchestrating microservice communication)
// ============================================================================
interface OrderPayload {
  orderId: string;
  customer: string;
  items: string[];
  total: number;
}

function isOrderPayload(data: any): data is OrderPayload {
  return (
    typeof data === "object" &&
    data !== null &&
    typeof data.orderId === "string" &&
    typeof data.customer === "string" &&
    Array.isArray(data.items) &&
    typeof data.total === "number"
  );
}

interface PaymentPayload {
  orderId: string;
  amount: number;
  status: "SUCCESS" | "FAILED";
  transactionId: string;
}

function isPaymentPayload(data: any): data is PaymentPayload {
  return (
    typeof data === "object" &&
    data !== null &&
    typeof data.orderId === "string" &&
    typeof data.amount === "number" &&
    (data.status === "SUCCESS" || data.status === "FAILED") &&
    typeof data.transactionId === "string"
  );
}

async function ecommerceSagaExample() {
  printHeader("Scenario 1: E-Commerce Microservices Event Saga");

  const orderClient = new KafkaClient({ clientId: "order-service" });
  const paymentClient = new KafkaClient({ clientId: "payment-service" });
  const emailClient = new KafkaClient({ clientId: "notification-service" });

  await orderClient.connect();
  await paymentClient.connect();
  await emailClient.connect();

  // Find high-water mark so we only process new events produced by this run
  const startOffset = await getTopicHighWatermark(orderClient, SHARED_TOPIC);
  console.log(`${colors.dim}  [Setup] Topic starting high-water mark offset is: ${startOffset}${colors.reset}`);

  // Step 1.1: Order service publishes customer purchases
  printStep(1, "Order Service placing customer orders");
  const orders: OrderPayload[] = [
    { orderId: "ORD-101", customer: "Alice", items: ["Cyberpunk Keyboard", "Wrist Rest"], total: 129.98 },
    { orderId: "ORD-102", customer: "Bob", items: ["Ultrawide 34\" Monitor"], total: 449.99 },
    { orderId: "ORD-103", customer: "Charlie", items: ["USB-C Travel Hub"], total: 39.50 },
  ];

  for (const order of orders) {
    const envelope = createEventEnvelope("OrderPlaced", order.orderId, "order-service", order);
    const result = await orderClient.produce(SHARED_TOPIC, 0, order.orderId, JSON.stringify(envelope));
    console.log(`${colors.green}  ✅ Order Placed -> ${order.orderId} (Customer: ${order.customer}) | Offset: ${result.offset}${colors.reset}`);
  }

  // Inject a real corrupted poison-pill event to demonstrate that our safe parsing handles it perfectly
  console.log(`${colors.dim}  [Demo] Injecting a corrupted poison-pill event to demonstrate system resilience...${colors.reset}`);
  await orderClient.produce(SHARED_TOPIC, 0, "POISON-PILL", '{"invalid-json": true, "payload": "corrupted"}');

  // Step 1.2: Payment service consumes the orders and processes billing
  printStep(2, "Payment Service reacting to orders & processing credit cards");
  
  // Track where the payment service produces its events
  const paymentProduceOffsets: bigint[] = [];

  await runConsumerPoll(
    paymentClient,
    SHARED_TOPIC,
    "OrderPayload",
    "OrderPlaced",
    isOrderPayload,
    startOffset,
    5,
    async (event) => {
      console.log(`  💳 Processing payment for order ${colors.bright}${event.payload.orderId}${colors.reset} ($${event.payload.total})`);
      
      const payment: PaymentPayload = {
        orderId: event.payload.orderId,
        amount: event.payload.total,
        status: "SUCCESS",
        transactionId: `TXN-${Math.floor(100000 + Math.random() * 900000)}`,
      };

      const envelope = createEventEnvelope("PaymentProcessed", event.correlationId, "payment-service", payment);
      const result = await paymentClient.produce(SHARED_TOPIC, 0, payment.orderId, JSON.stringify(envelope));
      paymentProduceOffsets.push(result.offset);
      console.log(`     ↳ Transact success: ${payment.transactionId} | Produced to '${SHARED_TOPIC}' Offset: ${result.offset}`);
    }
  );

  // Step 1.3: Notification service listens for payments
  printStep(3, "Notification Service compiling records for checkout status updates");
  
  // We scan from the first payment event produced to ensure we see them all
  const emailStartOffset = paymentProduceOffsets.length > 0 ? paymentProduceOffsets[0] : startOffset;

  await runConsumerPoll(
    emailClient,
    SHARED_TOPIC,
    "PaymentPayload",
    "PaymentProcessed",
    isPaymentPayload,
    emailStartOffset,
    10,
    async (event) => {
      console.log(`${colors.green}  ✉️  Email Alert Sent: "Hey customer, payment for order ${event.payload.orderId} was processed successfully (Txn: ${event.payload.transactionId})!"${colors.reset}`);
    }
  );

  await orderClient.close();
  await paymentClient.close();
  await emailClient.close();
}

// ============================================================================
// 2. Structured System Logging Pipeline
// ============================================================================
interface LogPayload {
  level: "INFO" | "WARN" | "ERROR";
  service: string;
  message: string;
  traceId: string;
}

function isLogPayload(data: any): data is LogPayload {
  return (
    typeof data === "object" &&
    data !== null &&
    (data.level === "INFO" || data.level === "WARN" || data.level === "ERROR") &&
    typeof data.service === "string" &&
    typeof data.message === "string" &&
    typeof data.traceId === "string"
  );
}

async function loggingExample() {
  printHeader("Scenario 2: Distributed Trace Log Streamer");

  const logClient = new KafkaClient({ clientId: "log-daemon" });
  await logClient.connect();

  const startOffset = await getTopicHighWatermark(logClient, SHARED_TOPIC);

  printStep(1, "API Gateways and Databases shipping telemetry logs");
  const traceId = `tr-${Math.random().toString(36).substring(2, 9)}`;
  const logs: LogPayload[] = [
    { level: "INFO", service: "auth-api", message: "JWT verify successful for user_993", traceId },
    { level: "WARN", service: "payment-gateway", message: "3D Secure latency spike detected (1850ms)", traceId },
    { level: "ERROR", service: "user-db", message: "Postgres pool connection timed out (max_idle exceeded)", traceId },
    { level: "INFO", service: "notification-broker", message: "Email delivery scheduled", traceId },
  ];

  for (const log of logs) {
    const envelope = createEventEnvelope("AppTelemetryLog", traceId, log.service, log);
    const result = await logClient.produce(SHARED_TOPIC, 0, `${log.level}:${log.service}`, JSON.stringify(envelope));
    console.log(`  📦 Log shipped [${log.level}] from ${colors.bright}${log.service}${colors.reset} | Offset: ${result.offset}`);
  }

  printStep(2, "Log Concentrator filtering for high-priority ERROR logs");
  await runConsumerPoll(
    logClient,
    SHARED_TOPIC,
    "LogPayload",
    "AppTelemetryLog",
    isLogPayload,
    startOffset,
    5,
    async (event) => {
      if (event.payload.level === "ERROR") {
        console.log(`${colors.red}  🚨 CRITICAL ERROR DETECTED in Service '${event.payload.service}'!${colors.reset}`);
        console.log(`     Message: "${event.payload.message}"`);
        console.log(`     Telemetry Context: TraceID=${event.payload.traceId} | EventID=${event.eventId} | Client=${event.sender}`);
      } else {
        console.log(`${colors.dim}  [Log Consumer] Ignored non-critical log (${event.payload.level}) from ${event.payload.service}${colors.reset}`);
      }
    }
  );

  await logClient.close();
}

// ============================================================================
// 3. Event Sourcing Pattern (Audit Ledger)
// ============================================================================
type BankEvent =
  | { type: "opened"; accountId: string; initialBalance: number; clientName: string }
  | { type: "deposited"; accountId: string; amount: number }
  | { type: "withdrawn"; accountId: string; amount: number }
  | { type: "transferred"; from: string; to: string; amount: number };

function isBankEvent(data: any): data is BankEvent {
  if (typeof data !== "object" || data === null || typeof data.type !== "string") {
    return false;
  }
  switch (data.type) {
    case "opened":
      return typeof data.accountId === "string" && typeof data.initialBalance === "number" && typeof data.clientName === "string";
    case "deposited":
    case "withdrawn":
      return typeof data.accountId === "string" && typeof data.amount === "number";
    case "transferred":
      return typeof data.from === "string" && typeof data.to === "string" && typeof data.amount === "number";
    default:
      return false;
  }
}

async function eventSourcingExample() {
  printHeader("Scenario 3: Audit Ledger and Event Sourcing");

  const ledgerClient = new KafkaClient({ clientId: "ledger-bank" });
  await ledgerClient.connect();

  const startOffset = await getTopicHighWatermark(ledgerClient, SHARED_TOPIC);

  printStep(1, "Appending immutable bank account events");
  const events: BankEvent[] = [
    { type: "opened", accountId: "ACC-5001", initialBalance: 1200, clientName: "Diana Prince" },
    { type: "deposited", accountId: "ACC-5001", amount: 350 },
    { type: "withdrawn", accountId: "ACC-5001", amount: 150 },
    { type: "transferred", from: "ACC-5001", to: "ACC-9902", amount: 400 },
  ];

  for (const event of events) {
    const envelope = createEventEnvelope("BankLedgerTransaction", event.type, "bank-system", event);
    const result = await ledgerClient.produce(SHARED_TOPIC, 0, event.type, JSON.stringify(envelope));
    console.log(`  💸 Event [${event.type}] recorded | Offset: ${result.offset}`);
  }

  printStep(2, "Replaying audit logs to calculate balances projection");
  const ledgerProjections: Record<string, { owner?: string; balance: number }> = {};

  await runConsumerPoll(
    ledgerClient,
    SHARED_TOPIC,
    "BankEvent",
    "BankLedgerTransaction",
    isBankEvent,
    startOffset,
    5,
    async (event, offset) => {
      const payload = event.payload;
      switch (payload.type) {
        case "opened":
          ledgerProjections[payload.accountId] = {
            owner: payload.clientName,
            balance: payload.initialBalance,
          };
          console.log(`  [Audit #${offset}] Opened account ${payload.accountId} (${payload.clientName}) with initial $${payload.initialBalance}`);
          break;
        case "deposited":
          if (!ledgerProjections[payload.accountId]) ledgerProjections[payload.accountId] = { balance: 0 };
          ledgerProjections[payload.accountId].balance += payload.amount;
          console.log(`  [Audit #${offset}] Deposited $${payload.amount} to ${payload.accountId}`);
          break;
        case "withdrawn":
          if (!ledgerProjections[payload.accountId]) ledgerProjections[payload.accountId] = { balance: 0 };
          ledgerProjections[payload.accountId].balance -= payload.amount;
          console.log(`  [Audit #${offset}] Withdrew $${payload.amount} from ${payload.accountId}`);
          break;
        case "transferred":
          if (!ledgerProjections[payload.from]) ledgerProjections[payload.from] = { balance: 0 };
          if (!ledgerProjections[payload.to]) ledgerProjections[payload.to] = { balance: 0 };
          ledgerProjections[payload.from].balance -= payload.amount;
          ledgerProjections[payload.to].balance += payload.amount;
          console.log(`  [Audit #${offset}] Transferred $${payload.amount} from ${payload.from} to ${payload.to}`);
          break;
      }
    }
  );

  printStep(3, "Final Account Ledger Projection State");
  console.log(`  ${colors.bright}Financial Projections Balance Sheet:${colors.reset}`);
  for (const [id, value] of Object.entries(ledgerProjections)) {
    const ownerInfo = value.owner ? ` (${value.owner})` : "";
    console.log(`   🏦 Account ${colors.bright}${id}${colors.reset}${ownerInfo}: ${colors.green}$${value.balance.toFixed(2)}${colors.reset}`);
  }

  await ledgerClient.close();
}

// ============================================================================
// 4. Real-time Telemetry Processing (IoT metrics and alerts)
// ============================================================================
interface TelemetryPayload {
  deviceId: string;
  metric: "temperature" | "humidity" | "voltage";
  value: number;
  unit: string;
}

function isTelemetryPayload(data: any): data is TelemetryPayload {
  return (
    typeof data === "object" &&
    data !== null &&
    typeof data.deviceId === "string" &&
    (data.metric === "temperature" || data.metric === "humidity" || data.metric === "voltage") &&
    typeof data.value === "number" &&
    typeof data.unit === "string"
  );
}

async function sensorDataExample() {
  printHeader("Scenario 4: High-Throughput IoT Telemetry processing");

  const ioTClient = new KafkaClient({ clientId: "iot-gateway" });
  await ioTClient.connect();

  const startOffset = await getTopicHighWatermark(ioTClient, SHARED_TOPIC);

  printStep(1, "Devices publishing physical properties measurements");
  const readings: TelemetryPayload[] = [
    { deviceId: "SENS-A01", metric: "temperature", value: 34.5, unit: "C" },
    { deviceId: "SENS-A01", metric: "temperature", value: 41.2, unit: "C" },
    { deviceId: "SENS-B09", metric: "temperature", value: 92.5, unit: "C" }, // Anomalous heat spike
    { deviceId: "SENS-A01", metric: "voltage", value: 4.8, unit: "V" },
    { deviceId: "SENS-B09", metric: "temperature", value: 96.1, unit: "C" }, // Continues to climb!
  ];

  for (const reading of readings) {
    const envelope = createEventEnvelope("DeviceTelemetry", reading.deviceId, "edge-firmware", reading);
    await ioTClient.produce(SHARED_TOPIC, 0, reading.deviceId, JSON.stringify(envelope));
    console.log(`  📡 [IoT Sensor] ${reading.deviceId} -> ${reading.metric}=${reading.value}${reading.unit} produced`);
  }

  printStep(2, "Stream Processor assessing heat thresholds for system core safety");
  const temperatures: number[] = [];
  const alertThreshold = 80.0;

  await runConsumerPoll(
    ioTClient,
    SHARED_TOPIC,
    "TelemetryPayload",
    "DeviceTelemetry",
    isTelemetryPayload,
    startOffset,
    5,
    async (event) => {
      const payload = event.payload;
      if (payload.metric === "temperature") {
        temperatures.push(payload.value);
        if (payload.value > alertThreshold) {
          console.log(`${colors.red}  🚨 [STREAM ALERT] High heat registered on device ${payload.deviceId}! Current: ${payload.value}°C (Threshold: ${alertThreshold}°C)${colors.reset}`);
        } else {
          console.log(`  [IoT Safe] temperature within margins for ${payload.deviceId}: ${payload.value}°C`);
        }
      }
    }
  );

  const avgTemp = temperatures.reduce((s, c) => s + c, 0) / temperatures.length;
  console.log(`\n  📈 Analytics Engine: Average temp read over batch: ${avgTemp.toFixed(1)}°C`);

  await ioTClient.close();
}

// ============================================================================
// 5. Broker Topology & Protocols Audit
// ============================================================================
async function topicDiscoveryExample() {
  printHeader("Scenario 5: Broker Topology Discovery and Protocols");

  const adminClient = new KafkaClient({ clientId: "system-admin" });
  await adminClient.connect();

  printStep(1, "Querying broker for supported broker API protocols");
  const apis = await adminClient.getApiVersions();
  const apiNames: Record<number, string> = {
    0: "Produce",
    1: "Fetch",
    2: "ListOffsets",
    3: "Metadata",
    18: "ApiVersions",
    85: "DescribeTopicPartitions",
  };

  console.log(`  ${colors.bright}Supported API Keys List:${colors.reset}`);
  for (const api of apis.slice(0, 6)) {
    const name = apiNames[api.apiKey] ?? `UnknownAPI(${api.apiKey})`;
    console.log(`   ⚙️  ${name.padEnd(25)} | protocol versions support: v${api.min} to v${api.max}`);
  }

  printStep(2, "Discovering partition mappings & metadata for isolated topics");
  const targets = ["test-topic", "multi-partition-topic"];
  const topicsInfo = await adminClient.listTopics(targets);

  for (const topic of topicsInfo) {
    if (topic.errorCode !== 0) {
      console.log(`${colors.yellow}  ⚠️  Topic ${topic.name} error code: ${topic.errorCode}${colors.reset}`);
      continue;
    }
    console.log(`  🗂️  Topic: ${colors.bright}${topic.name}${colors.reset}`);
    for (const part of topic.partitions) {
      console.log(`     ↳ Partition ID: ${part.id} | Controller Broker Leader ID: ${part.leader} | Status Error: ${part.errorCode}`);
    }
  }

  await adminClient.close();
}

// ============================================================================
// Orchestrator - Main Execution Entrypoint
// ============================================================================
async function main() {
  console.log(`\n${colors.bright}${colors.green}🏁 Starting Kafka Client Advanced Scenarios Demonstration Suite...${colors.reset}`);
  
  try {
    // Run the professional event pipeline simulations
    await ecommerceSagaExample();
    await loggingExample();
    await eventSourcingExample();
    await sensorDataExample();
    await topicDiscoveryExample();

    console.log(`\n${colors.bright}${colors.green}🎉 All advanced scenarios completed successfully without errors!${colors.reset}\n`);
    process.exit(0);
  } catch (e: any) {
    console.error(`\n${colors.red}❌ Runner crashed: ${e.message}${colors.reset}`);
    process.exit(1);
  }
}

main();
