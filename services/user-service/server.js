const path = require("path");
const crypto = require("crypto");
const grpc = require("@grpc/grpc-js");
const protoLoader = require("@grpc/proto-loader");
const db = require("./db");

const { publishUserCreated } = require("./kafkaProducer");
const startKafkaConsumer = require("./kafkaConsumer");

const PROTO_PATH = path.join(__dirname, "../../proto/user.proto");

const packageDefinition = protoLoader.loadSync(PROTO_PATH, {
  keepCase: false,
  longs: String,
  enums: String,
  defaults: true,
  oneofs: true,
});

const userProto = grpc.loadPackageDefinition(packageDefinition).user;

const userService = {
    createUser: async (call, callback) => {
        const { name, email, role } = call.request;
        const id = crypto.randomUUID();
      
        db.run(
          "INSERT INTO users (id, name, email, role) VALUES (?, ?, ?, ?)",
          [id, name, email, role],
          async function (err) {
            if (err) {
              return callback({
                code: grpc.status.INVALID_ARGUMENT,
                message: err.message,
              });
            }
      
            try {
              await publishUserCreated({
                type: "USER_CREATED",
                userId: id,
                name,
                email,
                role,
                createdAt: new Date().toISOString(),
              });
            } catch (kafkaError) {
              console.log("Kafka user.created erreur:", kafkaError.message);
            }
      
            callback(null, {
              user: { id, name, email, role },
            });
          }
        );
      },

  getUser: (call, callback) => {
    const { id } = call.request;

    db.get("SELECT * FROM users WHERE id = ?", [id], (err, row) => {
      if (err) {
        return callback({
          code: grpc.status.INTERNAL,
          message: err.message,
        });
      }

      if (!row) {
        return callback({
          code: grpc.status.NOT_FOUND,
          message: "Utilisateur non trouvé",
        });
      }

      callback(null, { user: row });
    });
  },

  listUsers: (call, callback) => {
    db.all("SELECT * FROM users", [], (err, rows) => {
      if (err) {
        return callback({
          code: grpc.status.INTERNAL,
          message: err.message,
        });
      }

      callback(null, { users: rows });
    });
  },

  updateUser: (call, callback) => {
    const { id, name, email, role } = call.request;

    db.run(
      "UPDATE users SET name = ?, email = ?, role = ? WHERE id = ?",
      [name, email, role, id],
      function (err) {
        if (err) {
          return callback({
            code: grpc.status.INVALID_ARGUMENT,
            message: err.message,
          });
        }

        if (this.changes === 0) {
          return callback({
            code: grpc.status.NOT_FOUND,
            message: "Utilisateur non trouvé",
          });
        }

        callback(null, {
          user: { id, name, email, role },
        });
      }
    );
  },

  deleteUser: (call, callback) => {
    const { id } = call.request;

    db.run("DELETE FROM users WHERE id = ?", [id], function (err) {
      if (err) {
        return callback({
          code: grpc.status.INTERNAL,
          message: err.message,
        });
      }

      callback(null, { success: this.changes > 0 });
    });
  },
};

const server = new grpc.Server();
server.addService(userProto.UserService.service, userService);

server.bindAsync(
    "0.0.0.0:50051",
    grpc.ServerCredentials.createInsecure(),
    async (err, port) => {
      if (err) {
        console.error("Erreur User Service:", err);
        return;
      }
  
      console.log(`User Service gRPC démarré sur le port ${port}`);
  
      try {
        await startKafkaConsumer();
      } catch (kafkaError) {
        console.log("Kafka non démarré pour User Service:", kafkaError.message);
      }
    }
  );
