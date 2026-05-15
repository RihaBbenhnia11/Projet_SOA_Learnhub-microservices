const { Kafka } = require("kafkajs");

const kafka = new Kafka({
  clientId: "inscription-service",
  brokers: ["localhost:9092"],
});

const producer = kafka.producer();
let connected = false;

async function connectProducer() {
  if (!connected) {
    await producer.connect();
    connected = true;
    console.log("Kafka Producer connecté dans Inscription Service");
  }
}

async function publishInscriptionCreated(event) {
  await connectProducer();

  await producer.send({
    topic: "inscription.created",
    messages: [
      {
        key: event.courseId,
        value: JSON.stringify(event),
      },
    ],
  });
}

async function publishLessonCompleted(event) {
  await connectProducer();

  await producer.send({
    topic: "lesson.completed",
    messages: [
      {
        key: event.userId,
        value: JSON.stringify(event),
      },
    ],
  });
}

module.exports = {
  publishInscriptionCreated,
  publishLessonCompleted,
};