const { Kafka } = require("kafkajs");
const { faker } = require("@faker-js/faker");

const kafka = new Kafka({
  clientId: "order-producer",
  brokers: ["redpanda:9092"],
});

const producer = kafka.producer();

function generateOrderEvent() {
  const events = ["order.created", "order.updated", "order.cancelled"];
  const event = events[Math.floor(Math.random() * events.length)];
  return {
    event_type: ,
    order_id: faker.string.uuid(),
    user_id: faker.number.int({ min: 1, max: 1000 }),
    amount: Number(faker.commerce.price()),
    currency: "BRL",
    created_at: new Date().toISOString(),
  };
}

async function connectWithRetry(maxAttempts = 30) {
  let attempt = 0;

  while (true) {
    try {
      attempt++;
      await producer.connect();
      return;
    } catch (err) {
      if (attempt >= maxAttempts) throw err;
      const delay = Math.min(attempt * 1000, 10000);
      console.log(`Kafka not ready. Retry ${attempt}/${maxAttempts} in ${delay}ms`);
      await new Promise((r) => setTimeout(r, delay));
    }
  }
}

async function start() {
  await connectWithRetry();
  console.log("Order producer started");

  const topic = "order_events";

  setInterval(async () => {
    try {
      const event = generateOrderEvent();

      await producer.send({
        topic,
        messages: [
          {
            key: event.order_id,
            value: JSON.stringify(event),
          },
        ],
      });

      console.log("Order event sent:", event);
    } catch (err) {
      console.error("Producer error:", err);
    }
  }, 2000);
}

async function shutdown() {
  try {
    await producer.disconnect();
  } finally {
    process.exit(0);
  }
}

process.on("SIGINT", shutdown);
process.on("SIGTERM", shutdown);

start().catch((err) => {
  console.error("Failed to start producer:", err);
  process.exit(1);
});
