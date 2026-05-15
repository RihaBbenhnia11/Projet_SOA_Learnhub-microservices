const { Kafka } = require("kafkajs");
const crypto = require("crypto");
const db = require("./db");

const kafka = new Kafka({
  clientId: "user-service",
  brokers: ["localhost:9092"],
});

const consumer = kafka.consumer({
  groupId: "user-service-group",
});

function saveActivity(userId, type, description) {
  const id = crypto.randomUUID();

  db.run(
    "INSERT INTO activities (id, userId, type, description, createdAt) VALUES (?, ?, ?, ?, ?)",
    [id, userId || "system", type, description, new Date().toISOString()],
    function (err) {
      if (err) {
        console.error("Erreur insertion activity:", err.message);
      } else {
        console.log("Activity enregistrée:", description);
      }
    }
  );
}

async function startKafkaConsumer() {
  await consumer.connect();

  await consumer.subscribe({
    topic: "course.created",
    fromBeginning: false,
  });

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

      console.log("Kafka event reçu dans User Service:", topic, event);

      if (topic === "course.created") {
        saveActivity(
          event.instructorId,
          "COURSE_CREATED",
          `Instructor ${event.instructorId} created course ${event.courseTitle}`
        );
      }

      if (topic === "inscription.created") {
        saveActivity(
          event.userId,
          "INSCRIPTION_CREATED",
          `User ${event.userId} joined course ${event.courseId}`
        );
      }

      if (topic === "lesson.completed") {
        saveActivity(
          event.userId,
          "LESSON_COMPLETED",
          `User ${event.userId} completed lesson ${event.lessonId}`
        );
      }
    },
  });
}

module.exports = startKafkaConsumer;