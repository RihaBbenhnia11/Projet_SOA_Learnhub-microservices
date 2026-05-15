const { Kafka } = require("kafkajs");

const kafka = new Kafka({
  clientId: "course-service",
  brokers: ["localhost:9092"],
});

const producer = kafka.producer();
let connected = false;

async function connectProducer() {
  if (!connected) {
    await producer.connect();
    connected = true;
    console.log("Kafka Producer connecté dans Course Service");
  }
}

async function publishCourseCreated(event) {
  await connectProducer();

  await producer.send({
    topic: "course.created",
    messages: [
      {
        key: event.courseId,
        value: JSON.stringify(event),
      },
    ],
  });
}

module.exports = {
  publishCourseCreated,
};