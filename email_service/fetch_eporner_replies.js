import fs from "node:fs/promises";
import path from "node:path";
import readline from "node:readline/promises";
import { stdin as input, stdout as output } from "node:process";
import { fileURLToPath } from "node:url";
import dotenv from "dotenv";
import { google } from "googleapis";
import { MongoClient } from "mongodb";

const EMAIL_DIR = path.resolve(path.dirname(fileURLToPath(import.meta.url)));
const REPO_ROOT = path.resolve(EMAIL_DIR, "..");

dotenv.config({ path: path.join(REPO_ROOT, ".env") });
dotenv.config({ path: path.join(EMAIL_DIR, ".env"), override: true });

const TOKEN_PATH = path.join(EMAIL_DIR, "token.json");
const CREDENTIALS_PATH = path.join(EMAIL_DIR, "credentials.json");
const OUTPUT_PATH = path.join(EMAIL_DIR, "eporner_unread_reply_links.json");

const GMAIL_SCOPES = [
  "https://www.googleapis.com/auth/gmail.readonly",
  "https://www.googleapis.com/auth/gmail.modify",
  "https://www.googleapis.com/auth/gmail.send",
];
const GMAIL_LABEL = "Eporner-replies";
const TARGET_PHRASE =
  "in response to your message, we would like to inform you that the following user uploaded materials have been removed:";
const URL_REGEX = /https?:\/\/[^\s<>"')\]]+/g;

const MONGO_URI = process.env.MONGO_URI || "mongodb://localhost:27017";
const MONGO_DB = "websiteTrackers";
const MONGO_COLLECTION = "scraper_table";
const MONGO_LINK_FIELD = "infringing_link";
const STATUS_REMOVED = "Removed";
const REMOVAL_DETECTED_FIELD = "removal_detected_at";

function parseArgs() {
  const argv = process.argv.slice(2);
  return {
    authOnly: argv.includes("--auth-only"),
    maxMessages: parseIntArg(argv, "--max-messages"),
  };
}

function parseIntArg(argv, name) {
  const idx = argv.findIndex((arg) => arg === name);
  if (idx === -1 || idx + 1 >= argv.length) return 0;
  const value = Number(argv[idx + 1]);
  return Number.isFinite(value) && value > 0 ? Math.floor(value) : 0;
}

function decodeBase64Url(raw = "") {
  if (!raw) return "";
  const normalized = raw.replace(/-/g, "+").replace(/_/g, "/");
  return Buffer.from(normalized, "base64").toString("utf8");
}

function stripHtmlTags(html) {
  return html
    .replace(/<style[\s\S]*?<\/style>/gi, " ")
    .replace(/<script[\s\S]*?<\/script>/gi, " ")
    .replace(/<br\s*\/?>/gi, "\n")
    .replace(/<\/p>/gi, "\n")
    .replace(/<[^>]+>/g, " ")
    .replace(/&nbsp;/gi, " ")
    .replace(/&amp;/gi, "&")
    .replace(/&lt;/gi, "<")
    .replace(/&gt;/gi, ">")
    .replace(/\s+\n/g, "\n")
    .replace(/\n{3,}/g, "\n\n");
}

function walkPartsForMime(parts, mimeType) {
  if (!Array.isArray(parts)) return "";
  for (const part of parts) {
    if (part.mimeType === mimeType && part.body?.data) {
      return decodeBase64Url(part.body.data);
    }
    const nested = walkPartsForMime(part.parts, mimeType);
    if (nested) return nested;
  }
  return "";
}

function extractMessageBody(payload) {
  if (!payload) return "";
  if (payload.mimeType === "text/plain" && payload.body?.data) {
    return decodeBase64Url(payload.body.data);
  }
  const plain = walkPartsForMime(payload.parts, "text/plain");
  if (plain) return plain;
  const html = payload.mimeType === "text/html" && payload.body?.data
    ? decodeBase64Url(payload.body.data)
    : walkPartsForMime(payload.parts, "text/html");
  return html ? stripHtmlTags(html) : "";
}

function headerValue(headers, name) {
  if (!Array.isArray(headers)) return "";
  const found = headers.find((h) => h?.name?.toLowerCase() === name.toLowerCase());
  return found?.value || "";
}

function uniqueLinks(text) {
  const matches = text.match(URL_REGEX) || [];
  const seen = new Set();
  const out = [];
  for (const raw of matches) {
    const clean = raw.trim().replace(/[),.;!?]+$/g, "");
    if (!clean || seen.has(clean)) continue;
    seen.add(clean);
    out.push(clean);
  }
  return out;
}

async function readJson(filePath) {
  const raw = await fs.readFile(filePath, "utf8");
  return JSON.parse(raw);
}

async function writeJson(filePath, data) {
  await fs.writeFile(filePath, `${JSON.stringify(data, null, 2)}\n`, "utf8");
}

function getClientConfig(credentials) {
  const cfg = credentials.installed || credentials.web;
  if (!cfg?.client_id || !cfg?.client_secret || !cfg?.redirect_uris?.length) {
    throw new Error("Invalid credentials.json format: missing OAuth client config.");
  }
  return cfg;
}

async function getOAuthClient() {
  const credentials = await readJson(CREDENTIALS_PATH);
  const token = await readJson(TOKEN_PATH);
  const cfg = getClientConfig(credentials);

  const oAuth2Client = new google.auth.OAuth2(
    cfg.client_id,
    cfg.client_secret,
    cfg.redirect_uris[0]
  );
  oAuth2Client.setCredentials(token);

  oAuth2Client.on("tokens", async (newTokens) => {
    try {
      const merged = { ...token, ...newTokens };
      await writeJson(TOKEN_PATH, merged);
    } catch (err) {
      console.error("Failed to persist refreshed token:", err.message);
    }
  });

  return { oAuth2Client, cfg };
}

async function tokenHasModifyScope() {
  const token = await readJson(TOKEN_PATH);
  const scopes = Array.isArray(token.scopes)
    ? token.scopes
    : typeof token.scope === "string"
      ? token.scope.split(" ")
      : [];
  return scopes.includes("https://www.googleapis.com/auth/gmail.modify");
}

async function runAuthBootstrap() {
  const credentials = await readJson(CREDENTIALS_PATH);
  const cfg = getClientConfig(credentials);
  const oAuth2Client = new google.auth.OAuth2(
    cfg.client_id,
    cfg.client_secret,
    cfg.redirect_uris[0]
  );

  const authUrl = oAuth2Client.generateAuthUrl({
    access_type: "offline",
    scope: GMAIL_SCOPES,
    prompt: "consent",
  });

  console.log("Open this URL in your browser and authorize:");
  console.log(authUrl);

  const rl = readline.createInterface({ input, output });
  try {
    const code = (await rl.question("\nPaste the authorization code here: ")).trim();
    if (!code) {
      throw new Error("No authorization code provided.");
    }
    const { tokens } = await oAuth2Client.getToken(code);
    if (!tokens?.access_token && !tokens?.refresh_token) {
      throw new Error("Did not receive OAuth tokens.");
    }
    await writeJson(TOKEN_PATH, tokens);
    console.log(`Token saved to ${TOKEN_PATH}`);
  } finally {
    rl.close();
  }
}

async function fetchUnreadMessageIds(gmail, maxMessages) {
  const messageIds = [];
  let pageToken = undefined;

  while (true) {
    const resp = await gmail.users.messages.list({
      userId: "me",
      q: `label:${GMAIL_LABEL} is:unread`,
      maxResults: 100,
      pageToken,
    });
    const messages = resp.data.messages || [];
    for (const msg of messages) {
      if (msg.id) messageIds.push(msg.id);
      if (maxMessages > 0 && messageIds.length >= maxMessages) {
        return messageIds;
      }
    }
    pageToken = resp.data.nextPageToken || undefined;
    if (!pageToken) return messageIds;
  }
}

async function markMessageRead(gmail, messageId) {
  if (!messageId) return;
  await gmail.users.messages.modify({
    userId: "me",
    id: messageId,
    requestBody: {
      removeLabelIds: ["UNREAD"],
    },
  });
}

async function findMongoMatches(collection, links) {
  if (!links.length) return [];
  const matches = await collection
    .find({ [MONGO_LINK_FIELD]: { $in: links } }, { projection: { _id: 1, [MONGO_LINK_FIELD]: 1 } })
    .toArray();
  return matches.map((doc) => ({
    id: String(doc._id),
    link: doc[MONGO_LINK_FIELD],
  }));
}

async function main() {
  const args = parseArgs();
  if (args.authOnly) {
    await runAuthBootstrap();
    return;
  }

  const hasModifyInToken = await tokenHasModifyScope();
  if (!hasModifyInToken) {
    throw new Error(
      "Current token does not have Gmail modify scope. Run `node fetch_eporner_replies.js --auth-only` once to grant gmail.modify."
    );
  }

  const { oAuth2Client } = await getOAuthClient();
  const gmailApi = google.gmail({ version: "v1", auth: oAuth2Client });

  const mongoClient = new MongoClient(MONGO_URI);
  try {
    await mongoClient.connect();
    const collection = mongoClient.db(MONGO_DB).collection(MONGO_COLLECTION);

    const startedAt = new Date().toISOString();
    const unreadMessageIds = await fetchUnreadMessageIds(gmailApi, args.maxMessages);

    const results = [];
    let matchedPhraseMessages = 0;
    let totalExtractedLinks = 0;
    let totalMongoMatches = 0;
    let totalMongoUpdated = 0;
    let totalEmailsMarkedRead = 0;

    for (const id of unreadMessageIds) {
      const message = await gmailApi.users.messages.get({
        userId: "me",
        id,
        format: "full",
      });
      const payload = message.data.payload;
      const textBody = extractMessageBody(payload);
      const phraseIndex = textBody.indexOf(TARGET_PHRASE);
      if (phraseIndex === -1) continue;

      matchedPhraseMessages += 1;
      const afterPhrase = textBody.slice(phraseIndex + TARGET_PHRASE.length);
      const extractedLinks = uniqueLinks(afterPhrase);
      totalExtractedLinks += extractedLinks.length;

      const mongoMatches = await findMongoMatches(collection, extractedLinks);
      totalMongoMatches += mongoMatches.length;
      const matchedSet = new Set(mongoMatches.map((m) => m.link));
      const nonMatches = extractedLinks.filter((link) => !matchedSet.has(link));

      let mongoUpdatedCount = 0;
      let emailMarkedRead = false;
      if (mongoMatches.length > 0) {
        const removalDetectedAt = new Date().toISOString();
        const updateResult = await collection.updateMany(
          { [MONGO_LINK_FIELD]: { $in: Array.from(matchedSet) } },
          {
            $set: {
              status: STATUS_REMOVED,
              [REMOVAL_DETECTED_FIELD]: removalDetectedAt,
            },
          }
        );
        mongoUpdatedCount = updateResult?.modifiedCount ?? 0;
        totalMongoUpdated += mongoUpdatedCount;
        await markMessageRead(gmailApi, message.data.id || "");
        totalEmailsMarkedRead += 1;
        emailMarkedRead = true;
      }

      results.push({
        messageId: message.data.id || "",
        threadId: message.data.threadId || "",
        subject: headerValue(payload?.headers, "Subject"),
        from: headerValue(payload?.headers, "From"),
        date: headerValue(payload?.headers, "Date"),
        extractedLinks,
        matchesInMongo: mongoMatches,
        nonMatches,
        mongoUpdatedCount,
        emailMarkedRead,
      });
    }

    const report = {
      startedAt,
      completedAt: new Date().toISOString(),
      gmailQuery: `label:${GMAIL_LABEL} is:unread`,
      targetPhrase: TARGET_PHRASE,
      mongo: {
        db: MONGO_DB,
        collection: MONGO_COLLECTION,
        linkField: MONGO_LINK_FIELD,
      },
      totals: {
        unreadScanned: unreadMessageIds.length,
        matchedPhraseMessages,
        linksExtracted: totalExtractedLinks,
        linksMatchedInMongo: totalMongoMatches,
        linksNotMatchedInMongo: totalExtractedLinks - totalMongoMatches,
        linksMarkedRemoved: totalMongoUpdated,
        emailsMarkedRead: totalEmailsMarkedRead,
      },
      messages: results,
    };

    await writeJson(OUTPUT_PATH, report);

    console.log("Eporner unread reply fetch complete");
    console.log(`Unread scanned: ${report.totals.unreadScanned}`);
    console.log(`Messages with exact phrase: ${report.totals.matchedPhraseMessages}`);
    console.log(`Links extracted: ${report.totals.linksExtracted}`);
    console.log(`Links matched in Mongo: ${report.totals.linksMatchedInMongo}`);
    console.log(`Links not matched in Mongo: ${report.totals.linksNotMatchedInMongo}`);
    console.log(`Links marked Removed: ${report.totals.linksMarkedRemoved}`);
    console.log(`Emails marked read: ${report.totals.emailsMarkedRead}`);
    console.log(`JSON output: ${OUTPUT_PATH}`);
  } finally {
    await mongoClient.close();
  }
}

main().catch((err) => {
  console.error("fetch_eporner_replies failed:", err.message);
  process.exit(1);
});
