import { WebClient } from "@slack/web-api";
import { MongoClient, GridFSBucket, ObjectId } from "mongodb";
import fs from "node:fs/promises";
import fsSync from "node:fs";
import os from "node:os";
import path from "node:path";
import { fileURLToPath } from "node:url";

const __filename = fileURLToPath(import.meta.url);
const __dirname = path.dirname(__filename);

let dotenvLoaded = false;
try {
  const dotenv = await import("dotenv");
  const envCandidates = [
    path.join(process.cwd(), ".env"),
    path.join(process.cwd(), "key.env"),
    path.join(__dirname, ".env"),
    path.join(__dirname, "key.env"),
  ];
  for (const envPath of envCandidates) {
    if (fsSync.existsSync(envPath)) {
      dotenv.default.config({ path: envPath });
      dotenvLoaded = true;
    }
  }
} catch {
  console.log("[WARN] dotenv not installed; using process.env only");
}

const MONGO_URI = process.env.MONGO_URI || "mongodb://localhost:27017";
const MONGO_DB = "websiteTrackers";
const MONGO_COLLECTION = "scraper_table";
const GRIDFS_BUCKET_NAME = "screenshots";

const AIRTABLE_API_KEY = process.env.AIRTABLE_API_KEY || "";
const AIRTABLE_BASE_ID = "appAj9t0FTPDTWDW4";
const AIRTABLE_TABLE_ID = "tblG4ySfi13Qh0LDM";
const AIRTABLE_URL = `https://api.airtable.com/v0/${AIRTABLE_BASE_ID}/${AIRTABLE_TABLE_ID}`;
const AIRTABLE_FIELDS = ["client_name", "channel_id", "customer"];

const SLACK_API_BASE = "https://slack.com/api";
const PER_CHANNEL_LIMIT = 100;

function normalizeKey(value) {
  return String(value ?? "").trim().toLowerCase();
}

function normalizeCustomer(value) {
  return String(value ?? "").trim().toUpperCase();
}

const CUSTOMER_TO_ENV = {
  MOXY: "MOXY_SLACK_BOT_TOKEN",
  UNLEASH: "UNLEASH_SLACK_BOT_TOKEN",
  FANFIX: "FANFIX_SLACK_BOT_TOKEN",
  TAKEDOWNS: "TAKEDOWNS_SLACK_BOT_TOKEN",
};

const CUSTOMER_TO_ENV_NORMALIZED = Object.fromEntries(
  Object.entries(CUSTOMER_TO_ENV).map(([key, value]) => [normalizeCustomer(key), value])
);

const STATUS_REMOVED = "Removed";

function logStep(tag, message) {
  const stamp = new Date().toISOString();
  console.log(`[${tag}] ${stamp} ${message}`);
}

function logSection(title) {
  const line = "=".repeat(80);
  console.log(`\n${line}`);
  console.log(title);
  console.log(line);
}

function parseArgs(argv) {
  const args = { client: null, limit: 0, dryRun: false };
  for (let i = 2; i < argv.length; i += 1) {
    const arg = argv[i];
    if (arg === "--client") {
      args.client = argv[i + 1] || null;
      i += 1;
      continue;
    }
    if (arg === "--limit") {
      const value = Number(argv[i + 1]);
      args.limit = Number.isFinite(value) && value > 0 ? Math.floor(value) : 0;
      i += 1;
      continue;
    }
    if (arg === "--dry-run") {
      args.dryRun = true;
    }
  }
  return args;
}

function normalizeAirtableValue(value) {
  if (Array.isArray(value)) {
    return value.length ? String(value[0]).trim() : "";
  }
  return value == null ? "" : String(value).trim();
}

async function fetchAirtableRecords() {
  if (!AIRTABLE_API_KEY) {
    throw new Error("AIRTABLE_API_KEY not set. Add it to your .env file.");
  }
  const headers = { Authorization: `Bearer ${AIRTABLE_API_KEY}` };
  const params = new URLSearchParams();
  for (const field of AIRTABLE_FIELDS) {
    params.append("fields[]", field);
  }

  const records = [];
  let offset = "";
  while (true) {
    if (offset) params.set("offset", offset);
    const url = `${AIRTABLE_URL}?${params.toString()}`;
    const resp = await fetch(url, { headers, method: "GET" });
    if (resp.status === 401) {
      throw new Error(
        "Airtable returned 401 Unauthorized. Check AIRTABLE_API_KEY in your .env file."
      );
    }
    if (!resp.ok) {
      const body = await resp.text();
      throw new Error(`Airtable error ${resp.status}: ${body.slice(0, 500)}`);
    }
    const data = await resp.json();
    records.push(...(data.records || []));
    offset = data.offset || "";
    if (!offset) break;
  }
  return records;
}

async function fetchClientSlackRouting() {
  const records = await fetchAirtableRecords();
  const routing = {};
  for (const rec of records) {
    const fields = rec.fields || {};
    const name = normalizeAirtableValue(fields.client_name);
    const channelId = normalizeAirtableValue(fields.channel_id);
    const key = normalizeKey(name);
    if (!key || !channelId) continue;
    const customer = normalizeAirtableValue(fields.customer) || null;
    routing[key] = { channel_id: channelId, customer, client_name: name };
  }
  return routing;
}

function envNameForCustomer(customer) {
  if (!customer) return { envName: null, reason: "no customer in Airtable" };
  const name = normalizeCustomer(customer);
  if (!name) return { envName: null, reason: "no customer in Airtable" };
  const envName = CUSTOMER_TO_ENV_NORMALIZED[name];
  if (!envName) {
    return {
      envName: null,
      reason: `unknown customer ${JSON.stringify(name)} (expected one of ${Object.keys(
        CUSTOMER_TO_ENV
      ).join(", ")})`,
    };
  }
  return { envName, reason: "" };
}

function buildMessageText(clientName, link) {
  return (
    "<!channel> Great news! :tada: We have removed the following link for " +
    `${clientName}. :muscle:\n\nURL : ${link}`
  );
}

function coerceObjectId(value) {
  if (!value) return null;
  if (value instanceof ObjectId) return value;
  const raw = String(value);
  try {
    return new ObjectId(raw);
  } catch {
    return null;
  }
}

async function readGridFsBuffer(bucket, fileId) {
  const oid = coerceObjectId(fileId);
  if (!oid) return null;
  return new Promise((resolve, reject) => {
    const chunks = [];
    const stream = bucket.openDownloadStream(oid);
    stream.on("data", (chunk) => chunks.push(chunk));
    stream.on("error", (err) => reject(err));
    stream.on("end", () => resolve(Buffer.concat(chunks)));
  });
}

function slackErrorMessage(err) {
  if (!err) return "unknown_error";
  if (typeof err === "string") return err;
  return err?.data?.error || err?.message || "unknown_error";
}

async function slackJoinChannelIfPossible(client, channelId) {
  try {
    const body = await client.conversations.join({ channel: channelId });
    return { ok: true, joined: Boolean(body.channel?.is_member) };
  } catch (err) {
    return { ok: false, error: slackErrorMessage(err) };
  }
}

async function slackUploadV2(client, channelId, initialComment, filename, filePath) {
  return client.files.uploadV2({
    channel_ids: [channelId],
    initial_comment: initialComment,
    filename,
    file: fsSync.createReadStream(filePath),
  });
}

async function slackUploadLegacy(client, channelId, initialComment, filename, filePath) {
  return client.files.upload({
    channels: channelId,
    initial_comment: initialComment,
    filename,
    file: fsSync.createReadStream(filePath),
  });
}

async function slackUploadWithFallback(client, channelId, initialComment, filename, filePath) {
  try {
    const uploadResp = await slackUploadV2(
      client,
      channelId,
      initialComment,
      filename,
      filePath
    );
    return { uploadResp, used: "v2" };
  } catch (err) {
    const errMsg = slackErrorMessage(err);
    const needed = err?.data?.needed || "";
    const provided = err?.data?.provided || "";
    logStep(
      "SLACK",
      `v2 upload failed: ${errMsg}${needed ? ` needed=${needed}` : ""}${
        provided ? ` provided=${provided}` : ""
      }`
    );

    if (
      errMsg.includes("unknown_method") ||
      errMsg.includes("method_not_supported") ||
      errMsg.includes("method_deprecated")
    ) {
      const uploadResp = await slackUploadLegacy(
        client,
        channelId,
        initialComment,
        filename,
        filePath
      );
      return { uploadResp, used: "legacy" };
    }
    throw err;
  }
}

function extractUploadFileId(uploadResp) {
  if (!uploadResp) return null;
  if (Array.isArray(uploadResp.files) && uploadResp.files.length > 0) {
    const fileObj = uploadResp.files[0];
    if (fileObj?.id) return fileObj.id;
    if (Array.isArray(fileObj?.files) && fileObj.files[0]?.id) return fileObj.files[0].id;
  }
  if (uploadResp.file?.id) return uploadResp.file.id;
  return null;
}

async function slackFetchFilePermalink(client, fileId) {
  if (!fileId) return null;
  try {
    const info = await client.files.info({ file: fileId });
    return info?.file?.permalink || null;
  } catch {
    return null;
  }
}

async function slackIsFileSharedToChannel(client, fileId, channelId) {
  if (!fileId || !channelId) return false;
  try {
    const info = await client.files.info({ file: fileId });
    const shares = info?.file?.shares || {};
    const channels = new Set();
    for (const scope of Object.values(shares)) {
      for (const list of Object.values(scope || {})) {
        for (const item of list || []) {
          if (item?.channel) channels.add(item.channel);
        }
      }
    }
    return channels.has(channelId);
  } catch {
    return false;
  }
}

function sleepMs(ms) {
  return new Promise((resolve) => setTimeout(resolve, ms));
}

async function slackWaitForFileShare(client, fileId, channelId, retries = 4, delayMs = 1500) {
  for (let i = 0; i < retries; i += 1) {
    if (await slackIsFileSharedToChannel(client, fileId, channelId)) return true;
    await sleepMs(delayMs);
  }
  return false;
}

async function slackPostMessage(client, channelId, text) {
  return client.chat.postMessage({
    channel: channelId,
    text,
    unfurl_links: false,
  });
}

async function writeTempPng(filename, buffer) {
  const safeName = String(filename || "screenshot.png").replace(/[^A-Za-z0-9._-]+/g, "_");
  const tmpDir = await fs.mkdtemp(path.join(os.tmpdir(), "slack-screens-"));
  const filePath = path.join(tmpDir, safeName);
  await fs.writeFile(filePath, buffer);
  return filePath;
}

async function fetchRemovedDocs(collection, clientName) {
  const query = {
    status: STATUS_REMOVED,
    infringing_link: { $type: "string", $ne: "" },
    slack_notified_at: { $exists: false },
  };
  if (clientName) query.client_name = clientName;
  return collection.find(query).toArray();
}

async function markSlackNotified(collection, docId) {
  const result = await collection.updateOne(
    { _id: docId },
    { $set: { status: STATUS_REMOVED, slack_notified_at: new Date().toISOString() } }
  );
  return result.modifiedCount || 0;
}

async function main() {
  const args = parseArgs(process.argv);
  logSection("Slack Removed Notifier (Node, files.uploadV2)");
  logStep("START", `client=${args.client || "(all)"} limit=${args.limit} dryRun=${args.dryRun}`);

  const mongoClient = new MongoClient(MONGO_URI);
  await mongoClient.connect();
  const db = mongoClient.db(MONGO_DB);
  const collection = db.collection(MONGO_COLLECTION);
  const bucket = new GridFSBucket(db, { bucketName: GRIDFS_BUCKET_NAME });

  let routing = {};
  try {
    logStep("Airtable", "loading client slack routing...");
    routing = await fetchClientSlackRouting();
    logStep("Airtable", `routing loaded (${Object.keys(routing).length} clients)`);
  } catch (err) {
    await mongoClient.close();
    throw err;
  }

  const docs = await fetchRemovedDocs(collection, args.client);
  logStep("FETCH", `removed rows to notify: ${docs.length}`);

  let okCount = 0;
  let skipCount = 0;
  let errCount = 0;
  const perChannelCount = new Map();

  for (const doc of docs) {
    const clientName = doc.client_name || "(unnamed)";
    const link = (doc.infringing_link || "").trim();
    const info = routing[normalizeKey(clientName)] || null;

    logSection(`Client: ${clientName}`);
    if (!info) {
      logStep("SKIP", "no channel_id in Airtable for this client");
      skipCount += 1;
      continue;
    }

    const channelId = info.channel_id || doc.channel_id || "";
    const customer = info.customer || doc.customer || null;
    if (!channelId) {
      logStep("SKIP", "channel_id missing for this client");
      skipCount += 1;
      continue;
    }
    const channelSent = perChannelCount.get(channelId) || 0;
    if (channelSent >= PER_CHANNEL_LIMIT) {
      logStep("SKIP", `channel ${channelId} reached limit ${PER_CHANNEL_LIMIT}`);
      skipCount += 1;
      continue;
    }
    const { envName, reason } = envNameForCustomer(customer);
    if (!envName) {
      logStep("SKIP", reason);
      skipCount += 1;
      continue;
    }

    const token = (process.env[envName] || "").trim();
    if (!token) {
      logStep("SKIP", `${envName} is not set in environment`);
      skipCount += 1;
      continue;
    }

    const slackClient = new WebClient(token);

    if (args.dryRun) {
      logStep("DRY", `would post message to Slack channel ${channelId}`);
      okCount += 1;
      perChannelCount.set(channelId, channelSent + 1);
      if (args.limit > 0 && okCount >= args.limit) break;
      continue;
    }

    try {
      const joinResult = await slackJoinChannelIfPossible(slackClient, channelId);
      if (joinResult.ok) {
        logStep("SLACK", `join check: is_member=${joinResult.joined}`);
      } else {
        logStep("SLACK", `join check failed: ${joinResult.error}`);
      }

      const messageText = buildMessageText(clientName, link);
      await slackPostMessage(slackClient, channelId, messageText);
      logStep("SLACK", "message posted to channel");

      const updated = await markSlackNotified(collection, doc._id);
      logStep("DB", `slack_notified_at set (modified=${updated})`);
      okCount += 1;
      perChannelCount.set(channelId, channelSent + 1);
      if (args.limit > 0 && okCount >= args.limit) break;
    } catch (err) {
      const message = err?.message || String(err);
      logStep("ERROR", message);
      if (err?.stack) {
        logStep("ERROR", `stack: ${err.stack.split("\n").slice(0, 2).join(" | ")}`);
      }
      errCount += 1;
      if (args.limit > 0 && okCount >= args.limit) break;
    }
  }

  logSection("Run Summary");
  if (args.dryRun) {
    logStep("DONE", `dry-run ok=${okCount} skipped=${skipCount} errors=${errCount}`);
  } else {
    logStep("DONE", `notified_ok=${okCount} skipped=${skipCount} errors=${errCount}`);
  }

  await mongoClient.close();
}

main().catch((err) => {
  logStep("FATAL", err.message || String(err));
  process.exit(1);
});
