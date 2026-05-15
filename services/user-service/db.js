const sqlite3 = require("sqlite3").verbose();

const db = new sqlite3.Database("./users.sqlite", (err) => {
  if (err) {
    console.error("Erreur SQLite:", err.message);
  } else {
    console.log("User Service connecté à SQLite3");
  }
});

db.run(`
  CREATE TABLE IF NOT EXISTS users (
    id TEXT PRIMARY KEY,
    name TEXT NOT NULL,
    email TEXT NOT NULL UNIQUE,
    role TEXT NOT NULL
  )
`);

db.run(`
  CREATE TABLE IF NOT EXISTS activities (
    id TEXT PRIMARY KEY,
    userId TEXT,
    type TEXT NOT NULL,
    description TEXT NOT NULL,
    createdAt TEXT NOT NULL
  )
`);

module.exports = db;