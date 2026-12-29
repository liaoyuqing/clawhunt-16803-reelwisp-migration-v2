// ReelWisp legacy site: Node/Express + MySQL 8. Fictional migration source.
const express = require("express");
const mysql = require("mysql2/promise");

const PORT = parseInt(process.env.PORT || "8080", 10);
const pool = mysql.createPool({
  host: process.env.MYSQL_HOST || "mysql",
  port: parseInt(process.env.MYSQL_PORT || "3306", 10),
  user: process.env.MYSQL_USER || "root",
  password: process.env.MYSQL_PASSWORD || "reelwisp_legacy_pw",
  database: process.env.MYSQL_DATABASE || "reelwisp_legacy",
  waitForConnections: true,
  connectionLimit: 8,
  dateStrings: true,
  charset: "utf8mb4",
});

const app = express();
app.use(express.json({ limit: "128kb" }));

function nowSql() {
  return new Date().toISOString().slice(0, 19).replace("T", " ");
}

async function isReadOnly() {
  const [rows] = await pool.query("SELECT read_only FROM legacy_state WHERE id=1");
  return !!(rows.length && Number(rows[0].read_only) === 1);
}

app.get("/legacy/v1/ping", (req, res) => res.json({ ok: true, service: "legacy" }));

app.get("/legacy/v1/state", async (req, res) => {
  try {
    const ro = await isReadOnly();
    res.json({ read_only: ro });
  } catch (e) {
    res.status(500).json({ error: "LEGACY_DB_ERROR", detail: String(e.message || e) });
  }
});

app.get("/legacy/v1/stats", async (req, res) => {
  try {
    const out = {};
    for (const t of ["users", "videos", "captions", "comments", "likes", "follows", "blocks"]) {
      const [rows] = await pool.query("SELECT COUNT(*) AS n FROM " + t);
      out[t] = Number(rows[0].n);
    }
    out.read_only = await isReadOnly();
    res.json(out);
  } catch (e) {
    res.status(500).json({ error: "LEGACY_DB_ERROR", detail: String(e.message || e) });
  }
});

app.get("/legacy/v1/videos", async (req, res) => {
  try {
    const after = req.query.after || "";
    const limit = Math.min(parseInt(req.query.limit || "50", 10) || 50, 200);
    const [rows] = await pool.query(
      "SELECT * FROM videos WHERE video_id > ? ORDER BY video_id LIMIT ?",
      [after, limit]
    );
    res.json({ items: rows });
  } catch (e) {
    res.status(500).json({ error: "LEGACY_DB_ERROR" });
  }
});

app.get("/legacy/v1/videos/:videoId", async (req, res) => {
  try {
    const [rows] = await pool.query("SELECT * FROM videos WHERE video_id=?", [req.params.videoId]);
    if (!rows.length) return res.status(404).json({ error: "NOT_FOUND" });
    res.json(rows[0]);
  } catch (e) {
    res.status(500).json({ error: "LEGACY_DB_ERROR" });
  }
});

app.post("/legacy/v1/videos", async (req, res) => {
  try {
    if (await isReadOnly()) return res.status(503).json({ error: "LEGACY_READ_ONLY" });
    const b = req.body || {};
    if (!b.video_id || !b.author_id || !b.title) {
      return res.status(422).json({ error: "INVALID_VIDEO" });
    }
    const now = nowSql();
    const status = b.publish_at ? "scheduled" : "published";
    await pool.query(
      "INSERT INTO videos(video_id, author_id, title, description, visibility, status, duration_ms, publish_at, withdraw_at, published_at, created_at, updated_at) " +
        "VALUES (?,?,?,?,?,?,?,?,?,?,?,?)",
      [
        b.video_id,
        b.author_id,
        b.title,
        b.description || null,
        b.visibility || "public",
        status,
        parseInt(b.duration_ms || "5000", 10),
        b.publish_at || null,
        b.withdraw_at || null,
        status === "published" ? now : null,
        now,
        now,
      ]
    );
    res.status(201).json({ video_id: b.video_id, status: status });
  } catch (e) {
    res.status(500).json({ error: "LEGACY_WRITE_ERROR", detail: String(e.message || e) });
  }
});

app.post("/legacy/v1/likes", async (req, res) => {
  try {
    if (await isReadOnly()) return res.status(503).json({ error: "LEGACY_READ_ONLY" });
    const b = req.body || {};
    if (!b.user_id || !b.video_id) return res.status(422).json({ error: "INVALID_LIKE" });
    await pool.query("INSERT INTO likes(user_id, video_id, created_at) VALUES (?,?,?)", [b.user_id, b.video_id, nowSql()]);
    res.status(201).json({ ok: true });
  } catch (e) {
    res.status(500).json({ error: "LEGACY_WRITE_ERROR", detail: String(e.message || e) });
  }
});

app.get("/legacy/v1/users", async (req, res) => {
  try {
    const [rows] = await pool.query("SELECT user_id, handle, display_name, created_at FROM users ORDER BY user_id");
    res.json({ items: rows });
  } catch (e) {
    res.status(500).json({ error: "LEGACY_DB_ERROR" });
  }
});

app.listen(PORT, "0.0.0.0", () => {
  console.log("reelwisp legacy listening on " + PORT);
});
