const { MongoClient } = require("mongodb");

const url = "mongodb://127.0.0.1:27017";
const client = new MongoClient(url);

let coursesCollection;

async function connectDB() {
  await client.connect();
  const db = client.db("learnhub_courses_db");
  coursesCollection = db.collection("courses");
  console.log("Course Service connecté à MongoDB");
}

function getCoursesCollection() {
  return coursesCollection;
}

module.exports = {
  connectDB,
  getCoursesCollection,
};
