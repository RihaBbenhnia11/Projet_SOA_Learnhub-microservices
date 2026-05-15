const path = require("path");
const crypto = require("crypto");
const grpc = require("@grpc/grpc-js");
const protoLoader = require("@grpc/proto-loader");

const {
  connectDB,
  getInscriptionsCollection,
} = require("./db");

const {
  publishInscriptionCreated,
  publishLessonCompleted,
} = require("./kafkaProducer");

const startKafkaConsumer = require("./kafkaConsumer");

const PROTO_PATH = path.join(__dirname, "../../proto/inscription.proto");

const packageDefinition = protoLoader.loadSync(PROTO_PATH, {
  keepCase: false,
  longs: String,
  enums: String,
  defaults: true,
  oneofs: true,
});

const inscriptionProto =
  grpc.loadPackageDefinition(packageDefinition).inscription;

function cleanInscription(inscription) {
  if (!inscription) return null;

  return {
    id: inscription.id,
    userId: inscription.userId,
    courseId: inscription.courseId,
    status: inscription.status,
    progress: inscription.progress,
  };
}

const inscriptionService = {
  createInscription: async (call, callback) => {
    try {
      const { userId, courseId } = call.request;

      if (!userId || !courseId) {
        return callback({
          code: grpc.status.INVALID_ARGUMENT,
          message: "userId et courseId sont obligatoires",
        });
      }

      const inscriptions = getInscriptionsCollection();

      const existing = await inscriptions.findOne({
        userId,
        courseId,
      });

      if (existing) {
        return callback({
          code: grpc.status.ALREADY_EXISTS,
          message: "Cet étudiant est déjà inscrit à ce cours",
        });
      }

      const inscription = {
        id: crypto.randomUUID(),
        userId,
        courseId,
        status: "active",
        progress: 0,
        completedLessons: [],
        createdAt: new Date().toISOString(),
      };

      await inscriptions.insertOne(inscription);

      // Kafka Producer: Inscription Service publie inscription.created
      try {
        await publishInscriptionCreated({
          type: "INSCRIPTION_CREATED",
          inscriptionId: inscription.id,
          userId,
          courseId,
          createdAt: inscription.createdAt,
        });

        console.log("Kafka event envoyé: inscription.created");
      } catch (kafkaError) {
        console.log(
          "Kafka inscription.created erreur:",
          kafkaError.message
        );
      }

      callback(null, {
        inscription: cleanInscription(inscription),
      });
    } catch (err) {
      callback({
        code: grpc.status.INTERNAL,
        message: err.message,
      });
    }
  },

  getInscription: async (call, callback) => {
    try {
      const { id } = call.request;

      const inscriptions = getInscriptionsCollection();

      const inscription = await inscriptions.findOne({
        id,
      });

      if (!inscription) {
        return callback({
          code: grpc.status.NOT_FOUND,
          message: "Inscription non trouvée",
        });
      }

      callback(null, {
        inscription: cleanInscription(inscription),
      });
    } catch (err) {
      callback({
        code: grpc.status.INTERNAL,
        message: err.message,
      });
    }
  },

  listInscriptionsByUser: async (call, callback) => {
    try {
      const { userId } = call.request;

      const inscriptions = getInscriptionsCollection();

      const result = await inscriptions
        .find({
          userId,
        })
        .toArray();

      callback(null, {
        inscriptions: result.map(cleanInscription),
      });
    } catch (err) {
      callback({
        code: grpc.status.INTERNAL,
        message: err.message,
      });
    }
  },

  completeLesson: async (call, callback) => {
    try {
      const { inscriptionId, lessonId } = call.request;

      if (!inscriptionId || !lessonId) {
        return callback({
          code: grpc.status.INVALID_ARGUMENT,
          message: "inscriptionId et lessonId sont obligatoires",
        });
      }

      const inscriptions = getInscriptionsCollection();

      const inscription = await inscriptions.findOne({
        id: inscriptionId,
      });

      if (!inscription) {
        return callback({
          code: grpc.status.NOT_FOUND,
          message: "Inscription non trouvée",
        });
      }

      const completedLessons = inscription.completedLessons || [];

      if (!completedLessons.includes(lessonId)) {
        completedLessons.push(lessonId);
      }

      const progress = Math.min(completedLessons.length * 25, 100);
      const status = progress === 100 ? "completed" : "active";

      await inscriptions.updateOne(
        {
          id: inscriptionId,
        },
        {
          $set: {
            completedLessons,
            progress,
            status,
          },
        }
      );

      const updatedInscription = await inscriptions.findOne({
        id: inscriptionId,
      });

      // Kafka Producer: Inscription Service publie lesson.completed
      try {
        await publishLessonCompleted({
          type: "LESSON_COMPLETED",
          inscriptionId,
          lessonId,
          userId: updatedInscription.userId,
          courseId: updatedInscription.courseId,
          progress,
          completedAt: new Date().toISOString(),
        });

        console.log("Kafka event envoyé: lesson.completed");
      } catch (kafkaError) {
        console.log(
          "Kafka lesson.completed erreur:",
          kafkaError.message
        );
      }

      callback(null, {
        inscription: cleanInscription(updatedInscription),
      });
    } catch (err) {
      callback({
        code: grpc.status.INTERNAL,
        message: err.message,
      });
    }
  },
};

async function main() {
  try {
    await connectDB();

    const server = new grpc.Server();

    server.addService(
      inscriptionProto.InscriptionService.service,
      inscriptionService
    );

    server.bindAsync(
      "0.0.0.0:50053",
      grpc.ServerCredentials.createInsecure(),
      async (err, port) => {
        if (err) {
          console.error("Erreur Inscription Service:", err);
          return;
        }

        console.log(`Inscription Service gRPC démarré sur le port ${port}`);

        // Kafka Consumer: Inscription Service consomme user.created et course.created
        try {
          await startKafkaConsumer();
          console.log("Kafka Consumer démarré dans Inscription Service");
        } catch (kafkaError) {
          console.log(
            "Kafka non démarré pour Inscription Service:",
            kafkaError.message
          );
        }
      }
    );
  } catch (err) {
    console.error("Erreur lancement Inscription Service:", err.message);
  }
}

main();