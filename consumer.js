const { Kafka } = require("kafkajs");

const kafka = new Kafka({
  clientId: "temperature-sensor-consumer",
  brokers: ["redpanda:9092"],
});

const consumer = kafka.consumer({ groupId: "temperature_sensor_consumer_group" });

async function connectWithRetry(maxAttempts = 30) {
  let attempt = 0;
  while (true) {
    try {
      attempt += 1;
      await consumer.connect();
      return;
    } catch (error) {
      if (attempt >= maxAttempts) {
        throw error;
      }
      const delayMs = Math.min(1000 * attempt, 10000);
      console.log(`Kafka not ready. Retry ${attempt}/${maxAttempts} in ${delayMs}ms...`);
      await new Promise((resolve) => setTimeout(resolve, delayMs));
    }
  }
}

async function start() {
  await connectWithRetry();
  await consumer.subscribe({ topic: "temperature_sensor_topic", fromBeginning: true });

  console.log("Starting Kafka consumer...");

  await consumer.run({
    eachMessage: async ({ message }) => {
      const value = message.value ? message.value.toString("utf8") : "";
      try {
        const data = JSON.parse(value);
        console.log("Received message:", data);
      } catch {
        console.log("Received message:", value);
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

start().catch((error) => {
  console.error("Failed to start consumer:", error);
  process.exit(1);
});
