const { MongoClient } = require("mongodb");

const url = "mongodb://127.0.0.1:27017";
const client = new MongoClient(url);

let inscriptionsCollection;
let userSnapshotsCollection;
let courseSnapshotsCollection;

async function connectDB() {
  await client.connect();

  const db = client.db("learnhub_inscriptions_db");

  inscriptionsCollection = db.collection("inscriptions");
  userSnapshotsCollection = db.collection("user_snapshots");
  courseSnapshotsCollection = db.collection("course_snapshots");

  console.log("Inscription Service connecté à MongoDB");
}

function getInscriptionsCollection() {
  return inscriptionsCollection;
}

function getUserSnapshotsCollection() {
  return userSnapshotsCollection;
}

function getCourseSnapshotsCollection() {
  return courseSnapshotsCollection;
}

module.exports = {
  connectDB,
  getInscriptionsCollection,
  getUserSnapshotsCollection,
  getCourseSnapshotsCollection,
};