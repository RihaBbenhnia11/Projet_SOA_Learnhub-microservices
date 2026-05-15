const path = require("path");
const grpc = require("@grpc/grpc-js");
const protoLoader = require("@grpc/proto-loader");

function loadProto(protoFile, packageName) {
  const protoPath = path.join(__dirname, "../proto", protoFile);

  const packageDefinition = protoLoader.loadSync(protoPath, {
    keepCase: false,
    longs: String,
    enums: String,
    defaults: true,
    oneofs: true,
  });

  return grpc.loadPackageDefinition(packageDefinition)[packageName];
}

const userProto = loadProto("user.proto", "user");
const courseProto = loadProto("course.proto", "course");
const inscriptionProto = loadProto("inscription.proto", "inscription");

const userClient = new userProto.UserService(
  "localhost:50051",
  grpc.credentials.createInsecure()
);

const courseClient = new courseProto.CourseService(
  "localhost:50052",
  grpc.credentials.createInsecure()
);

const inscriptionClient = new inscriptionProto.InscriptionService(
  "localhost:50053",
  grpc.credentials.createInsecure()
);

function grpcCall(client, method, data) {
  return new Promise((resolve, reject) => {
    client[method](data, (err, response) => {
      if (err) {
        reject(err);
      } else {
        resolve(response);
      }
    });
  });
}

module.exports = {
  userClient,
  courseClient,
  inscriptionClient,
  grpcCall,
};