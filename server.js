// bankrbot-tracker — Node.js backend
// Streams @bankrbot mentions from X API v2 and forwards them to the browser via SSE
//
// SETUP:
//   1. npm install express needle cors dotenv
//   2. Create a .env file with your X Bearer Token (see .env.example)
//   3. node server.js
//   4. Open bankrbot-tracker.html in your browser

require("dotenv").config();
const express = require("express");
const needle  = require("needle");
const cors    = require("cors");
const path    = require("path");

const app  = express();
const PORT = process.env.PORT || 3000;

const BEARER_TOKEN   = process.env.TWITTER_BEARER_TOKEN;
const STREAM_URL     = "https://api.twitter.com/2/tweets/search/stream";
const RULES_URL      = "https://api.twitter.com/2/tweets/search/stream/rules";
const STREAM_PARAMS  = "tweet.fields=created_at,author_id,text&expansions=author_id&user.fields=name,username,profile_image_url";

app.use(cors());
app.use(express.json());

// Serve the HTML file directly
app.use(express.static(path.join(__dirname)));

// ---------- Helpers ----------

function authHeader() {
  return { Authorization: `Bearer ${BEARER_TOKEN}` };
}

// Get current stream rules
async function getRules() {
  const res = await needle("get", RULES_URL, { headers: authHeader() });
  if (res.statusCode !== 200) throw new Error(`getRules failed: ${JSON.stringify(res.body)}`);
  return res.body;
}

// Delete all existing rules
async function deleteRules(ids) {
  if (!ids || !ids.length) return;
  const body = { delete: { ids } };
  const res  = await needle("post", RULES_URL, body, { json: true, headers: authHeader() });
  if (res.statusCode !== 200) throw new Error(`deleteRules failed: ${JSON.stringify(res.body)}`);
}

// Add @bankrbot mention rule
async function setRules() {
  const body = { add: [{ value: "@bankrbot", tag: "bankrbot mentions" }] };
  const res  = await needle("post", RULES_URL, body, { json: true, headers: authHeader() });
  if (res.statusCode !== 201) throw new Error(`setRules failed: ${JSON.stringify(res.body)}`);
  console.log("✅ Stream rule set:", JSON.stringify(res.body.data));
}

// Parse command from tweet text  e.g. "@bankrbot buy 1 SOL" → "buy"
function parseCommand(text) {
  const match = text.match(/@bankrbot\s+(\w+)/i);
  return match ? match[1].toLowerCase() : "other";
}

// Parse args (everything after the command word)
function parseArgs(text) {
  const match = text.match(/@bankrbot\s+\w+\s+(.*)/i);
  return match ? match[1].trim() : "";
}

// ---------- SSE clients ----------

let clients = [];

function broadcast(data) {
  const payload = `data: ${JSON.stringify(data)}\n\n`;
  clients.forEach(res => res.write(payload));
}

// SSE endpoint — browser connects here
app.get("/stream", (req, res) => {
  res.setHeader("Content-Type",  "text/event-stream");
  res.setHeader("Cache-Control", "no-cache");
  res.setHeader("Connection",    "keep-alive");
  res.flushHeaders();

  // Keep-alive ping every 15s
  const ping = setInterval(() => res.write(": ping\n\n"), 15000);
  clients.push(res);
  console.log(`🔌 Client connected. Total: ${clients.length}`);

  req.on("close", () => {
    clearInterval(ping);
    clients = clients.filter(c => c !== res);
    console.log(`🔌 Client disconnected. Total: ${clients.length}`);
  });
});

// ---------- X filtered stream ----------

async function connectStream() {
  if (!BEARER_TOKEN) {
    console.error("❌ TWITTER_BEARER_TOKEN not set in .env — running in demo mode (no live X data)");
    return;
  }

  // Reset rules then set ours
  try {
    const existing = await getRules();
    if (existing.data) await deleteRules(existing.data.map(r => r.id));
    await setRules();
  } catch (err) {
    console.error("❌ Failed to set stream rules:", err.message);
    return;
  }

  const url    = `${STREAM_URL}?${STREAM_PARAMS}`;
  const stream = needle.get(url, { headers: authHeader(), parse_response: false });

  stream.on("data", chunk => {
    const raw = chunk.toString().trim();
    if (!raw || raw === "\r\n") return; // heartbeat

    try {
      const json  = JSON.parse(raw);
      const tweet = json.data;
      const users = json.includes?.users || [];
      const author = users.find(u => u.id === tweet.author_id) || {};

      const initials = (author.name || "??")
        .split(" ")
        .map(w => w[0])
        .join("")
        .slice(0, 2)
        .toUpperCase();

      const mention = {
        id:       tweet.id,
        user:     author.name     || "Unknown",
        handle:   "@" + (author.username || "unknown"),
        initials,
        cmd:      parseCommand(tweet.text),
        args:     parseArgs(tweet.text),
        text:     tweet.text,
        ts:       new Date(tweet.created_at).getTime(),
      };

      console.log(`📥 ${mention.handle}: ${mention.text}`);
      broadcast(mention);

    } catch (_) {
      // not valid JSON (heartbeat or partial chunk) — ignore
    }
  });

  stream.on("error", err => {
    console.error("❌ Stream error:", err.message);
    console.log("🔄 Reconnecting in 10s...");
    setTimeout(connectStream, 10000);
  });

  stream.on("done", () => {
    console.warn("⚠️  Stream ended. Reconnecting in 10s...");
    setTimeout(connectStream, 10000);
  });

  console.log("🚀 Connected to X filtered stream — listening for @bankrbot mentions");
}

// ---------- Start ----------

app.listen(PORT, async () => {
  console.log(`\n🌐 Server running at http://localhost:${PORT}`);
  console.log(`📄 Open bankrbot-tracker.html in your browser\n`);
  await connectStream();
});
