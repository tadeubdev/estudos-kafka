const { Kafka } = require("kafkajs");

const kafka = new Kafka({
  clientId: "order-consumer",
  brokers: ["redpanda:9092"],
});

const consumer = kafka.consumer({
  groupId: "order_processing_group",
});

async function connectWithRetry(maxAttempts = 30) {
  let attempt = 0;

  while (true) {
    try {
      attempt++;
      await consumer.connect();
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

  await consumer.subscribe({
    topic: "order_events",
    fromBeginning: true,
  });

  console.log("Order consumer started");

  await consumer.run({
    eachMessage: async ({ message }) => {
      const raw = message.value?.toString("utf8");

      try {
        const event = JSON.parse(raw);

        console.log(
          `Order ${event.order_id} | amount ${event.amount} | source webhook`
        );

        // aqui seria:
        // - salvar no banco
        // - enviar email
        // - chamar outro serviço

      } catch {
        console.error("Invalid message:", raw);
      }
    },
  });
}

async function shutdown() {
  try {
    await consumer.disconnect();
  } finally {
    process.exit(0);
  }
}

process.on("SIGINT", shutdown);
process.on("SIGTERM", shutdown);

start().catch((err) => {
  console.error("Failed to start consumer:", err);
  process.exit(1);
});
