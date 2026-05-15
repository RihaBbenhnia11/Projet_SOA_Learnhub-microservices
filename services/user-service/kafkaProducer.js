const { Kafka } = require("kafkajs");

const kafka = new Kafka({
  clientId: "user-service",
  brokers: ["localhost:9092"],
});

const producer = kafka.producer();
let connected = false;

async function connectProducer() {
  if (!connected) {
    await producer.connect();
    connected = true;
    console.log("Kafka Producer connecté dans User Service");
  }
}

async function publishUserCreated(event) {
  await connectProducer();

  await producer.send({
    topic: "user.created",
    messages: [
      {
        key: event.userId,
        value: JSON.stringify(event),
      },
    ],
  });
}

module.exports = {
  publishUserCreated,
};