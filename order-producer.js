const express = require("express");
const { Kafka } = require("kafkajs");

const app = express();
app.use(express.json());

const kafka = new Kafka({
  clientId: "webhook-producer",
  brokers: ["redpanda:9092"],
});

const producer = kafka.producer();

async function connectWithRetry(maxAttempts = 30) {
  let attempt = 0;

  while (true) {
    try {
      attempt++;
      await producer.connect();
      console.log("Kafka producer connected");
      return;
    } catch (err) {
      if (attempt >= maxAttempts) throw err;
      const delay = Math.min(attempt * 1000, 10000);
      console.log(`Kafka not ready. Retry ${attempt}/${maxAttempts} in ${delay}ms`);
      await new Promise((r) => setTimeout(r, delay));
    }
  }
}

app.post("/webhook/order", async (req, res) => {
  const payload = req.body;

  if (!payload.order_id) {
    return res.status(400).json({ error: "order_id is required" });
  }

  const event = {
    event_type: "order.created",
    ...payload,
    received_at: new Date().toISOString(),
  };

  try {
    await producer.send({
      topic: "order_events",
      messages: [
        {
          key: payload.order_id,
          value: JSON.stringify(event),
        },
      ],
    });

    console.log("Webhook event published:", event);

    // resposta rápida (fire-and-forget)
    res.status(202).json({ status: "accepted" });
  } catch (err) {
    console.error("Failed to publish event:", err);
    res.status(500).json({ error: "internal_error" });
  }
});

async function start() {
  await connectWithRetry();

  const port = 3000;
  app.listen(port, () => {
    console.log(`Webhook listening on port ${port}`);
  });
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
  console.error("Failed to start webhook:", err);
  process.exit(1);
});
