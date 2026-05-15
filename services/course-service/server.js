const path = require("path");
const crypto = require("crypto");
const grpc = require("@grpc/grpc-js");
const protoLoader = require("@grpc/proto-loader");
const { connectDB, getCoursesCollection } = require("./db");
const startKafkaConsumer = require("./kafkaConsumer");
const { publishCourseCreated } = require("./kafkaProducer");
const PROTO_PATH = path.join(__dirname, "../../proto/course.proto");

const packageDefinition = protoLoader.loadSync(PROTO_PATH, {
  keepCase: false,
  longs: String,
  enums: String,
  defaults: true,
  oneofs: true,
});

const courseProto = grpc.loadPackageDefinition(packageDefinition).course;

function cleanCourse(course) {
  if (!course) return null;
  delete course._id;
  return course;
}

const courseService = {
  createCourse: async (call, callback) => {
    try {
      const { title, description, category, instructorId } = call.request;

      const course = {
        id: crypto.randomUUID(),
        title,
        description,
        category,
        instructorId,
        studentsCount: 0,
        lessonsCompletedCount: 0,
      };

      const courses = getCoursesCollection();
      await courses.insertOne(course);
      try {
        await publishCourseCreated({
          type: "COURSE_CREATED",
          courseId: course.id,
          courseTitle: title,
          category,
          instructorId,
          createdAt: new Date().toISOString(),
        });
      } catch (kafkaError) {
        console.log("Kafka course.created erreur:", kafkaError.message);
      }

      callback(null, { course });
    } catch (err) {
      callback({
        code: grpc.status.INTERNAL,
        message: err.message,
      });
    }
  },

  getCourse: async (call, callback) => {
    try {
      const courses = getCoursesCollection();
      const course = await courses.findOne({ id: call.request.id });

      if (!course) {
        return callback({
          code: grpc.status.NOT_FOUND,
          message: "Cours non trouvé",
        });
      }

      callback(null, { course: cleanCourse(course) });
    } catch (err) {
      callback({
        code: grpc.status.INTERNAL,
        message: err.message,
      });
    }
  },

  listCourses: async (call, callback) => {
    try {
      const courses = getCoursesCollection();
      const result = await courses.find({}).toArray();

      callback(null, {
        courses: result.map(cleanCourse),
      });
    } catch (err) {
      callback({
        code: grpc.status.INTERNAL,
        message: err.message,
      });
    }
  },

  searchCourses: async (call, callback) => {
    try {
      const keyword = call.request.keyword || "";
      const courses = getCoursesCollection();

      const result = await courses
        .find({
          $or: [
            { title: { $regex: keyword, $options: "i" } },
            { category: { $regex: keyword, $options: "i" } },
          ],
        })
        .toArray();

      callback(null, {
        courses: result.map(cleanCourse),
      });
    } catch (err) {
      callback({
        code: grpc.status.INTERNAL,
        message: err.message,
      });
    }
  },

  updateCourse: async (call, callback) => {
    try {
      const { id, title, description, category, instructorId } = call.request;
      const courses = getCoursesCollection();

      const result = await courses.updateOne(
        { id },
        {
          $set: {
            title,
            description,
            category,
            instructorId,
          },
        }
      );

      if (result.matchedCount === 0) {
        return callback({
          code: grpc.status.NOT_FOUND,
          message: "Cours non trouvé",
        });
      }

      const updatedCourse = await courses.findOne({ id });

      callback(null, {
        course: cleanCourse(updatedCourse),
      });
    } catch (err) {
      callback({
        code: grpc.status.INTERNAL,
        message: err.message,
      });
    }
  },

  deleteCourse: async (call, callback) => {
    try {
      const courses = getCoursesCollection();
      const result = await courses.deleteOne({ id: call.request.id });

      callback(null, {
        success: result.deletedCount > 0,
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
  await connectDB();

  const server = new grpc.Server();
  server.addService(courseProto.CourseService.service, courseService);

  server.bindAsync(
    "0.0.0.0:50052",
    grpc.ServerCredentials.createInsecure(),
    async (err, port) => {
      if (err) {
        console.error("Erreur Course Service:", err);
        return;
      }

      console.log(`Course Service gRPC démarré sur le port ${port}`);

      try {
        await startKafkaConsumer();
      } catch (kafkaError) {
        console.log(
          "Kafka non démarré pour Course Service:",
          kafkaError.message
        );
      }
    }
  );
}

main();
