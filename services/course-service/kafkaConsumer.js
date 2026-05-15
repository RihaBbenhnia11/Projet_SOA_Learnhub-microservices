const { Kafka } = require("kafkajs");
const { getCoursesCollection } = require("./db");

const kafka = new Kafka({
  clientId: "course-service",
  brokers: ["localhost:9092"],
});

const consumer = kafka.consumer({
  groupId: "course-service-group",
});

async function startKafkaConsumer() {
  await consumer.connect();

  await consumer.subscribe({
    topic: "inscription.created",
    fromBeginning: false,
  });

  await consumer.subscribe({
    topic: "lesson.completed",
    fromBeginning: false,
  });

  await consumer.run({
    eachMessage: async ({ topic, message }) => {
      const event = JSON.parse(message.value.toString());

      console.log("Kafka event reçu dans Course Service:", topic, event);

      const courses = getCoursesCollection();

      if (topic === "inscription.created") {
        await courses.updateOne(
          { id: event.courseId },
          { $inc: { studentsCount: 1 } }
        );

        console.log("studentsCount augmenté pour le cours:", event.courseId);
      }

      if (topic === "lesson.completed") {
        await courses.updateOne(
          { id: event.courseId },
          { $inc: { lessonsCompletedCount: 1 } }
        );

        console.log("lessonsCompletedCount augmenté pour le cours:", event.courseId);
      }
    },
  });
}

module.exports = startKafkaConsumer;