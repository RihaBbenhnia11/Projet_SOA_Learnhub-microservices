const fs = require("fs");
const path = require("path");
const express = require("express");
const cors = require("cors");
const { ApolloServer } = require("@apollo/server");
const { expressMiddleware } = require("@as-integrations/express4");

const resolvers = require("./resolvers");

const {
  userClient,
  courseClient,
  inscriptionClient,
  grpcCall,
} = require("./grpcClients");

const app = express();
const PORT = 3000;

app.use(cors());
app.use(express.json());

const typeDefs = fs.readFileSync(path.join(__dirname, "schema.gql"), "utf8");

async function startServer() {
  const apolloServer = new ApolloServer({
    typeDefs,
    resolvers,
  });

  await apolloServer.start();

  app.use("/graphql", expressMiddleware(apolloServer));

  app.get("/", (req, res) => {
    res.json({
      message: "LearnHub API Gateway",
      rest: "/api/users /api/courses /api/inscriptions",
      graphql: "/graphql",
    });
  });

  // USERS
  app.post("/api/users", async (req, res) => {
    try {
      const response = await grpcCall(userClient, "createUser", req.body);
      res.status(201).json(response.user);
    } catch (err) {
      res.status(400).json({ error: err.message });
    }
  });

  app.get("/api/users", async (req, res) => {
    try {
      const response = await grpcCall(userClient, "listUsers", {});
      res.json(response.users);
    } catch (err) {
      res.status(500).json({ error: err.message });
    }
  });

  app.get("/api/users/:id", async (req, res) => {
    try {
      const response = await grpcCall(userClient, "getUser", {
        id: req.params.id,
      });
      res.json(response.user);
    } catch (err) {
      res.status(404).json({ error: err.message });
    }
  });

  app.put("/api/users/:id", async (req, res) => {
    try {
      const response = await grpcCall(userClient, "updateUser", {
        id: req.params.id,
        ...req.body,
      });
      res.json(response.user);
    } catch (err) {
      res.status(400).json({ error: err.message });
    }
  });

  app.delete("/api/users/:id", async (req, res) => {
    try {
      const response = await grpcCall(userClient, "deleteUser", {
        id: req.params.id,
      });
      res.json({ success: response.success });
    } catch (err) {
      res.status(500).json({ error: err.message });
    }
  });

  // COURSES
  app.post("/api/courses", async (req, res) => {
    try {
      const response = await grpcCall(courseClient, "createCourse", req.body);
      res.status(201).json(response.course);
    } catch (err) {
      res.status(400).json({ error: err.message });
    }
  });

  app.get("/api/courses", async (req, res) => {
    try {
      const response = await grpcCall(courseClient, "listCourses", {});
      res.json(response.courses);
    } catch (err) {
      res.status(500).json({ error: err.message });
    }
  });

  app.get("/api/courses/search", async (req, res) => {
    try {
      const response = await grpcCall(courseClient, "searchCourses", {
        keyword: req.query.keyword || "",
      });
      res.json(response.courses);
    } catch (err) {
      res.status(500).json({ error: err.message });
    }
  });

  app.get("/api/courses/:id", async (req, res) => {
    try {
      const response = await grpcCall(courseClient, "getCourse", {
        id: req.params.id,
      });
      res.json(response.course);
    } catch (err) {
      res.status(404).json({ error: err.message });
    }
  });

  app.put("/api/courses/:id", async (req, res) => {
    try {
      const response = await grpcCall(courseClient, "updateCourse", {
        id: req.params.id,
        ...req.body,
      });
      res.json(response.course);
    } catch (err) {
      res.status(400).json({ error: err.message });
    }
  });

  app.delete("/api/courses/:id", async (req, res) => {
    try {
      const response = await grpcCall(courseClient, "deleteCourse", {
        id: req.params.id,
      });
      res.json({ success: response.success });
    } catch (err) {
      res.status(500).json({ error: err.message });
    }
  });

  // INSCRIPTIONS
  app.post("/api/inscriptions", async (req, res) => {
    try {
      const response = await grpcCall(
        inscriptionClient,
        "createInscription",
        req.body
      );
      res.status(201).json(response.inscription);
    } catch (err) {
      res.status(400).json({ error: err.message });
    }
  });

  app.get("/api/inscriptions/:id", async (req, res) => {
    try {
      const response = await grpcCall(inscriptionClient, "getInscription", {
        id: req.params.id,
      });
      res.json(response.inscription);
    } catch (err) {
      res.status(404).json({ error: err.message });
    }
  });

  app.get("/api/inscriptions/user/:userId", async (req, res) => {
    try {
      const response = await grpcCall(
        inscriptionClient,
        "listInscriptionsByUser",
        {
          userId: req.params.userId,
        }
      );
      res.json(response.inscriptions);
    } catch (err) {
      res.status(500).json({ error: err.message });
    }
  });

  app.post("/api/progress/complete-lesson", async (req, res) => {
    try {
      const response = await grpcCall(
        inscriptionClient,
        "completeLesson",
        req.body
      );
      res.json(response.inscription);
    } catch (err) {
      res.status(400).json({ error: err.message });
    }
  });

  app.listen(PORT, () => {
    console.log(`API Gateway démarrée sur http://localhost:${PORT}`);
    console.log(`GraphQL disponible sur http://localhost:${PORT}/graphql`);
  });
}

startServer();