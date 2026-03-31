const { EventEmitter } = require("events");
const { parseTs } = require("../utils/tsNormalize");
const { routeTopic } = require("../mqtt/topicRouter");
const qdb = require("../db/questdb");
const logger = require("../utils/logger");

const stats = { received: 0, written: 0, unhandled: 0, errors: 0 };

// Real-time event bus — socket server subscribes to 'data' events
const emitter = new EventEmitter();
emitter.setMaxListeners(100);

const REQUIRED_FIELDS = {
  heart_rate: ["value"],
  spo2: ["value"],
  blood_pressure: ["systolic", "diastolic"],
  temperature: ["body"],
  stress: ["value"],
  hrv: ["value"],
  respiration: ["value"],
  glucose: ["value"],
  steps: ["total"],
  sleep: ["date", "sleep_down", "sleep_up"],
  recovery: ["recovery_score"],
  alert: ["alert_type", "severity", "value"],
  status: ["status"],
};

const KNOWN_TYPES = Object.keys(REQUIRED_FIELDS);

// ── Main handler ──────────────────────────────────────────────────────────────

async function handleMessage(topic, payload) {
  stats.received++;
  if (topic.startsWith("prana/system")) return;

  const rawStr = payload.toString();
  const route = routeTopic(topic);
  if (!route) return;

  const { deviceId, subType } = route;

  let parsed;
  try {
    parsed = JSON.parse(rawStr);
  } catch (err) {
    stats.unhandled++;
    await qdb.writeUnhandled({
      ts: new Date(),
      device_mac: deviceId,
      topic,
      msg_type: null,
      reason: `JSON parse error: ${err.message}`,
      raw_payload: rawStr,
    });
    return;
  }

  // ── CASE 1: Bulk array — each item has its own type field ─────────────────
  if (Array.isArray(parsed)) {
    logger.debug("Bulk array received", { topic, count: parsed.length });
    for (const item of parsed) {
      await processSingleMessage(topic, deviceId, subType, item, rawStr);
    }
    return;
  }

  // ── CASE 2: Old bundle format — topic has /vitals sub-topic ──────────────
  // Payload has no type field but has a vitals{} wrapper object
  if (subType === "vitals" && !parsed.type && parsed.vitals) {
    await handleBundleFormat(topic, deviceId, parsed);
    return;
  }

  // ── CASE 3: Single message with type field ────────────────────────────────
  await processSingleMessage(topic, deviceId, subType, parsed, rawStr);
}

// ── Handle old bundle format: { vitals: { heart_rate: {}, spo2: {}, ... } } ─

async function handleBundleFormat(topic, deviceId, msg) {
  const mac = msg.device_mac || deviceId;
  const bundleTs = parseTs(msg.ts);
  const vitals = msg.vitals || {};

  // Map bundle vital keys → our type names
  const keyMap = {
    heart_rate: "heart_rate",
    spo2: "spo2",
    blood_pressure: "blood_pressure",
    temperature: "temperature",
    stress: "stress",
    hrv: "hrv",
    respiration_rate: "respiration",
    respiration: "respiration",
    glucose: "glucose",
    steps: "steps",
  };

  let writtenCount = 0;

  for (const [key, val] of Object.entries(vitals)) {
    if (!val || typeof val !== "object") continue;

    const type = keyMap[key];
    if (!type) {
      // Unknown vital key — goes to unhandled
      await qdb.writeUnhandled({
        ts: bundleTs,
        device_mac: mac,
        topic,
        msg_type: key,
        reason: `Unknown vital key in bundle: "${key}"`,
        raw_payload: JSON.stringify(val),
      });
      continue;
    }

    // Build a flat message from the bundle vital object
    const flatMsg = buildFlatMsg(type, val, mac, bundleTs);
    if (!flatMsg) continue;

    // Writers are buffered (sync) — they batch and flush to QuestDB
    routeToWriter(type, flatMsg);
    writtenCount++;

    // Emit for real-time socket subscribers
    emitter.emit("data", { type, device_mac: mac, ts: flatMsg.ts, ...stripMeta(flatMsg) });
  }

  if (writtenCount > 0) {
    stats.written += writtenCount;
    logger.info("Bundle written", {
      mac,
      vitalsCount: writtenCount,
      ts: bundleTs.toISOString(),
    });
  }
}

// Build a flat message from a bundle vital sub-object
function buildFlatMsg(type, val, mac, bundleTs) {
  const ts = parseTs(val.ts, bundleTs);
  const base = { device_mac: mac, ts };

  switch (type) {
    case "heart_rate":
      return { ...base, value: val.avg ?? val.value ?? null };
    case "spo2":
      return { ...base, value: val.avg ?? val.value ?? null };
    case "blood_pressure":
      return {
        ...base,
        systolic: val.systolic ?? null,
        diastolic: val.diastolic ?? null,
      };
    case "temperature":
      return {
        ...base,
        body: val.body ?? val.bodyTemp ?? null,
        surface: val.surface ?? val.surfaceTemp ?? null,
      };
    case "stress":
      return { ...base, value: val.value ?? null };
    case "hrv":
      return {
        ...base,
        value: val.value ?? null,
        hrv_type: val.hrv_type ?? val.hrvType ?? null,
      };
    case "respiration":
      return { ...base, value: val.avg ?? val.value ?? null };
    case "glucose":
      return { ...base, value: val.value ?? null, unit: val.unit ?? null };
    case "steps":
      return {
        ...base,
        total: val.total ?? null,
        distance_km: val.distance_km ?? val.distanceKm ?? null,
        calories_kcal: val.calories_kcal ?? val.caloriesKcal ?? null,
      };
    default:
      return null;
  }
}

// ── Process a single typed message ───────────────────────────────────────────

async function processSingleMessage(topic, deviceId, subType, msg, rawStr) {
  const mac = msg.device_mac || deviceId;
  const type = msg.type || subType || null;

  if (!type) {
    stats.unhandled++;
    await qdb.writeUnhandled({
      ts: new Date(),
      device_mac: mac,
      topic,
      msg_type: null,
      reason: "Cannot determine type — no type field and no sub-topic",
      raw_payload: rawStr,
    });
    return;
  }

  if (!KNOWN_TYPES.includes(type)) {
    stats.unhandled++;
    await qdb.writeUnhandled({
      ts: new Date(),
      device_mac: mac,
      topic,
      msg_type: type,
      reason: `Unknown type: "${type}"`,
      raw_payload: rawStr,
    });
    return;
  }

  const missing = REQUIRED_FIELDS[type].filter((f) => msg[f] == null);
  if (missing.length > 0) {
    stats.unhandled++;
    await qdb.writeUnhandled({
      ts: new Date(),
      device_mac: mac,
      topic,
      msg_type: type,
      reason: `Missing fields: ${missing.join(", ")}`,
      raw_payload: rawStr,
    });
    return;
  }

  const ts = parseTs(msg.ts);
  const flatMsg = { ...msg, device_mac: mac, ts };

  // Writers are buffered (sync) — they batch and flush to QuestDB
  routeToWriter(type, flatMsg);
  stats.written++;
  logger.info("Written", { type, mac, ts: ts.toISOString() });

  // Emit for real-time socket subscribers
  emitter.emit("data", { type, device_mac: mac, ts, ...stripMeta(flatMsg) });
}

// ── Writer router ─────────────────────────────────────────────────────────────

function routeToWriter(type, msg) {
  const { device_mac: mac, ts } = msg;
  switch (type) {
    case "heart_rate":
      qdb.writeHeartRate(ts, mac, msg.value);
      break;
    case "spo2":
      qdb.writeSpo2(ts, mac, msg.value);
      break;
    case "blood_pressure":
      qdb.writeBloodPressure(ts, mac, msg.systolic, msg.diastolic);
      break;
    case "temperature":
      qdb.writeTemperature(ts, mac, msg.body, msg.surface ?? null);
      break;
    case "stress":
      qdb.writeStress(ts, mac, msg.value);
      break;
    case "hrv":
      qdb.writeHrv(ts, mac, msg.value, msg.hrv_type ?? null);
      break;
    case "respiration":
      qdb.writeRespiration(ts, mac, msg.value);
      break;
    case "glucose":
      qdb.writeGlucose(ts, mac, msg.value, msg.unit ?? null);
      break;
    case "steps":
      qdb.writeSteps(
        ts,
        mac,
        msg.total,
        msg.distance_km ?? null,
        msg.calories_kcal ?? null,
      );
      break;
    case "sleep":
      qdb.writeSleep({ ...msg, ts, device_mac: mac });
      break;
    case "recovery":
      qdb.writeRecovery({
        ...msg,
        ts,
        device_mac: mac,
        hrv_score: msg.breakdown?.hrv_score ?? null,
        rhr_score: msg.breakdown?.rhr_score ?? null,
        sleep_score: msg.breakdown?.sleep_score ?? null,
      });
      break;
    case "alert":
      qdb.writeAlert({ ...msg, ts, device_mac: mac });
      break;
    case "status":
      qdb.writeStatus({ ...msg, ts, device_mac: mac });
      break;
  }
}

// Strip internal/redundant fields before emitting over socket
function stripMeta(msg) {
  const { device_mac, ts, type, breakdown, ...rest } = msg;
  return rest;
}

function getStats() {
  return { ...stats };
}
module.exports = { handleMessage, getStats, emitter };
