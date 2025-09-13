// server.js
const express = require("express");
const http = require("http");
const { Server } = require("socket.io");
const ZongJi = require("zongji");
const mysql = require("mysql2/promise");

const app = express();
const server = http.createServer(app);
const io = new Server(server, {
  cors: { origin: "*" },
});

const PORT = process.env.PORT || 3000;

const DB_HOST = "localhost";
const DB_USER = "root";
const DB_PASS = "root123";
const DB_NAME = "realtime_db";

const Z_HOST = "localhost";
const Z_USER = "repl_user";
const Z_PASS ="repl_pass";

let pool;

// REST endpoint to get snapshot (optional)
app.get("/orders/snapshot", async (req, res) => {
  try {
    const [rows] = await pool.query("SELECT * FROM orders ORDER BY updated_at DESC LIMIT 100");
    res.json(rows);
  } catch (err) {
    console.error("Snapshot error:", err);
    res.status(500).json({ error: "db error" });
  }
});

app.get("/", (req, res) => {
  res.sendFile(__dirname + "/index.html");
});

async function start() {
  pool = await mysql.createPool({
    host: DB_HOST,
    user: DB_USER,
    password: DB_PASS,
    database: DB_NAME,
    waitForConnections: true,
    connectionLimit: 10,
  });

  // configure zongji to watch the database and table
  const zongji = new ZongJi({
    host: Z_HOST,
    user: Z_USER,
    password: Z_PASS,
    // port: 3306 // set if non-default
  });

  zongji.on("ready", () => {
    console.log("ZongJi ready — listening to binlog events");
  });

  zongji.on("error", (err) => {
    console.error("ZongJi error:", err);
  });

  zongji.on("binlog", (event) => {
    // Interested events: writerows, updaterows, deleterows
    const eventName = event.getEventName();
    if (!["writerows", "updaterows", "deleterows"].includes(eventName)) {
      return;
    }

    const tableMap = event.tableMap && event.tableMap[event.tableId];
    const schema = tableMap ? tableMap.parentSchema : null;
    const table = tableMap ? tableMap.tableName : null;

    // only handle our DB/table
    if (schema !== DB_NAME || table !== "orders") return;

    // event.rows contains changed rows
    (event.rows || []).forEach((row) => {
      let payload = { op: null, data: null };

      if (eventName === "writerows") {
        payload.op = "INSERT";
        payload.data = row;
      } else if (eventName === "updaterows") {
        payload.op = "UPDATE";
        // row has {before, after}
        payload.data = row.after || row;
        payload.before = row.before;
      } else if (eventName === "deleterows") {
        payload.op = "DELETE";
        payload.data = row;
      }

      // Broadcast via Socket.IO
      io.emit("orders:update", payload);
      console.log("Emitted:", payload.op, payload.data && payload.data.id);
    });
  });

  // start zongji with filters to our DB and orders table
  zongji.start({
    serverId: 1, // ensure unique server id
    includeEvents: ["writerows", "updaterows", "deleterows"],
    includeSchema: {
      [DB_NAME]: ["orders"],
    },
  });

  // cleanly stop zongji on shutdown
  process.on("SIGINT", () => {
    console.log("Stopping zongji and exiting...");
    zongji.stop();
    process.exit();
  });
}

io.on("connection", (socket) => {
  console.log("Client connected:", socket.id);
  // optional: allow client to ask for snapshot
  socket.on("snapshot", async () => {
    try {
      const [rows] = await pool.query("SELECT * FROM orders ORDER BY updated_at DESC LIMIT 100");
      socket.emit("orders:snapshot", rows);
    } catch (err) {
      socket.emit("error", "snapshot error");
    }
  });

  socket.on("disconnect", () => {
    console.log("Client disconnected:", socket.id);
  });
});

// Start HTTP server then start DB/ZongJi
server.listen(PORT, async () => {
  console.log(`Server running at http://localhost:${PORT}`);
  try {
    await start();
  } catch (err) {
    console.error("Failed to start service:", err);
    process.exit(1);
  }
});
