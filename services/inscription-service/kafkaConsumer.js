const { Kafka } = require("kafkajs");
const {
  getUserSnapshotsCollection,
  getCourseSnapshotsCollection,
} = require("./db");

const kafka = new Kafka({
  clientId: "inscription-service",
  brokers: ["localhost:9092"],
});

const consumer = kafka.consumer({
  groupId: "inscription-service-group",
});

async function startKafkaConsumer() {
  await consumer.connect();

  await consumer.subscribe({
    topic: "user.created",
    fromBeginning: false,
  });

  await consumer.subscribe({
    topic: "course.created",
    fromBeginning: false,
  });

  await consumer.run({
    eachMessage: async ({ topic, message }) => {
      const event = JSON.parse(message.value.toString());

      console.log("Kafka event reçu dans Inscription Service:", topic, event);

      if (topic === "user.created") {
        const users = getUserSnapshotsCollection();

        await users.updateOne(
          { userId: event.userId },
          {
            $set: {
              userId: event.userId,
              name: event.name,
              email: event.email,
              role: event.role,
              createdAt: event.createdAt,
            },
          },
          { upsert: true }
        );

        console.log("User snapshot sauvegardé:", event.userId);
      }

      if (topic === "course.created") {
        const courses = getCourseSnapshotsCollection();

        await courses.updateOne(
          { courseId: event.courseId },
          {
            $set: {
              courseId: event.courseId,
              courseTitle: event.courseTitle,
              category: event.category,
              instructorId: event.instructorId,
              createdAt: event.createdAt,
            },
          },
          { upsert: true }
        );

        console.log("Course snapshot sauvegardé:", event.courseId);
      }
    },
  });
}

module.exports = startKafkaConsumer;