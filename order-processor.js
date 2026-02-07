const { Kafka } = require("kafkajs");

const kafka = new Kafka({
  clientId: "order-processor",
  brokers: ["redpanda:9092"],
});

const consumer = kafka.consumer({ groupId: "order_processor_group" });
const producer = kafka.producer();

async function connectWithRetry(client, maxAttempts = 30) {
  let attempt = 0;

  while (true) {
    try {
      attempt++;
      await client.connect();
      return;
    } catch {
      if (attempt >= maxAttempts) throw new Error("Kafka unavailable");
      const delay = Math.min(attempt * 1000, 10000);
      await new Promise((r) => setTimeout(r, delay));
    }
  }
}

async function start() {
  await connectWithRetry(consumer);
  await connectWithRetry(producer);

  await consumer.subscribe({
    topic: "order_events",
    fromBeginning: true,
  });

  console.log("Order processor started");

  await consumer.run({
    eachMessage: async ({ message }) => {
      const event = JSON.parse(message.value.toString());

      if (event.event_type !== "order.created") return;

      console.log("Processing order:", event.order_id);

      // simula processamento
      await new Promise((r) => setTimeout(r, 500));

      const paidEvent = {
        event_type: "order.paid",
        order_id: event.order_id,
        user_id: event.user_id,
        amount: event.amount,
        paid_at: new Date().toISOString(),
      };

      await producer.send({
        topic: "order_events",
        messages: [
          {
            key: event.order_id,
            value: JSON.stringify(paidEvent),
          },
        ],
      });

      console.log("Published order.paid:", paidEvent.order_id);
    },
  });
}

process.on("SIGINT", async () => {
  await consumer.disconnect();
  await producer.disconnect();
  process.exit(0);
});

start().catch(console.error);
