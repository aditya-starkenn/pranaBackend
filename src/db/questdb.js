const { Client, types } = require('pg');
const logger     = require('../utils/logger');

// Force pg to parse TIMESTAMP (without tz) as UTC, not local time.
// QuestDB stores everything as UTC — without this fix, pg applies the
// server's local timezone offset (e.g. IST +5:30) and shifts all reads.
types.setTypeParser(1114, (str) => new Date(str + 'Z'));       // TIMESTAMP
types.setTypeParser(1184, (str) => new Date(str));             // TIMESTAMPTZ

// ── Single-connection manager (connect on demand, close on idle) ────────────

const DB_CONFIG = {
  host:     process.env.QUESTDB_HOST     || 'localhost',
  port:     parseInt(process.env.QUESTDB_PORT) || 8812,
  user:     process.env.QUESTDB_USER     || 'admin',
  password: process.env.QUESTDB_PASSWORD || 'quest',
  database: process.env.QUESTDB_DATABASE || 'qdb',
};

const IDLE_TIMEOUT_MS   = 15_000;   // close connection after 15 s of no writes
const FLUSH_INTERVAL_MS = 500;      // flush buffer every 500 ms
const FLUSH_THRESHOLD   = 200;      // flush immediately if any table hits 200 rows

let pgClient   = null;
let idleTimer  = null;
let flushTimer = null;
let closing    = false;

// ── Write buffer: Map<tableName, { columns: string[], rows: any[][] }> ──────

const writeBuffer = new Map();

// ── Connection lifecycle ────────────────────────────────────────────────────

async function getClient() {
  if (pgClient) return pgClient;

  const client = new Client(DB_CONFIG);
  await client.connect();
  logger.info('QuestDB connected', { host: DB_CONFIG.host, port: DB_CONFIG.port });

  client.on('error', (err) => {
    logger.error('QuestDB connection error', { error: err.message });
    pgClient = null;              // mark stale so next call reconnects
  });

  pgClient = client;
  return pgClient;
}

function resetIdleTimer() {
  if (idleTimer) clearTimeout(idleTimer);
  if (closing) return;
  idleTimer = setTimeout(async () => {
    if (writeBuffer.size > 0) await flush();   // drain first
    await releaseConnection();
  }, IDLE_TIMEOUT_MS);
}

async function releaseConnection() {
  if (!pgClient) return;
  try {
    await pgClient.end();
    logger.info('QuestDB connection closed (idle)');
  } catch (err) {
    logger.error('QuestDB close error', { error: err.message });
  }
  pgClient = null;
}

// ── Startup / shutdown hooks ────────────────────────────────────────────────

async function connect() {
  // Verify connectivity on boot, then release — real connection acquired on first write
  const client = await getClient();
  logger.info('QuestDB pool ready', { host: DB_CONFIG.host, port: DB_CONFIG.port });
  resetIdleTimer();
}

async function close() {
  closing = true;
  if (flushTimer) { clearTimeout(flushTimer); flushTimer = null; }
  if (idleTimer)  { clearTimeout(idleTimer);  idleTimer  = null; }
  await flush();                   // drain remaining buffered rows
  await releaseConnection();
  logger.info('QuestDB pool closed');
}

// ── Low-level query with retry ──────────────────────────────────────────────

async function run(sql, values = [], retries = 3) {
  for (let attempt = 1; attempt <= retries; attempt++) {
    try {
      const client = await getClient();
      await client.query(sql, values);
      resetIdleTimer();
      return;
    } catch (err) {
      const isTransient = err.message.includes('NullPointerException') ||
                          err.message.includes('insertOp') ||
                          err.message.includes('Internal error') ||
                          err.message.includes('Connection terminated');

      if (isTransient) {
        pgClient = null;           // force reconnect on next attempt
        if (attempt < retries) {
          await new Promise((r) => setTimeout(r, attempt * 300));
          continue;
        }
      }

      logger.error('QuestDB query error', { error: err.message, sql: sql.slice(0, 120), attempt });
      throw err;
    }
  }
}

// ── Buffered write system ───────────────────────────────────────────────────

function bufferWrite(table, columns, values) {
  if (!writeBuffer.has(table)) {
    writeBuffer.set(table, { columns, rows: [] });
  }
  writeBuffer.get(table).rows.push(values);

  // Immediate flush if a single table exceeds threshold
  if (writeBuffer.get(table).rows.length >= FLUSH_THRESHOLD) {
    setImmediate(() => flush());
  }

  // Ensure periodic flush timer is running
  if (!flushTimer) {
    flushTimer = setTimeout(() => flush(), FLUSH_INTERVAL_MS);
  }
}

async function flush() {
  if (flushTimer) { clearTimeout(flushTimer); flushTimer = null; }

  const entries = [...writeBuffer.entries()];
  writeBuffer.clear();

  for (const [table, { columns, rows }] of entries) {
    if (rows.length === 0) continue;

    // Build multi-row INSERT:  INSERT INTO t (a,b,c) VALUES ($1,$2,$3),($4,$5,$6),...
    const colCount = columns.length;
    const placeholders = rows
      .map((_, i) => `(${columns.map((_, j) => `$${i * colCount + j + 1}`).join(',')})`)
      .join(',');

    const sql = `INSERT INTO ${table} (${columns.join(',')}) VALUES ${placeholders}`;
    const flatValues = rows.flat();

    try {
      await run(sql, flatValues);
    } catch (err) {
      logger.error('Batch write failed', { table, rowCount: rows.length, error: err.message });
    }
  }
}

// ── Vital Writers (buffered — non-blocking) ─────────────────────────────────

function writeHeartRate(ts, mac, value) {
  bufferWrite('prana_heart_rate', ['ts', 'device_mac', 'value'], [ts, mac, value]);
}

function writeSpo2(ts, mac, value) {
  bufferWrite('prana_spo2', ['ts', 'device_mac', 'value'], [ts, mac, value]);
}

function writeBloodPressure(ts, mac, systolic, diastolic) {
  bufferWrite('prana_blood_pressure', ['ts', 'device_mac', 'systolic', 'diastolic'], [ts, mac, systolic, diastolic]);
}

function writeTemperature(ts, mac, bodyTemp, surfaceTemp) {
  bufferWrite('prana_temperature', ['ts', 'device_mac', 'body_temp', 'surface_temp'], [ts, mac, bodyTemp, surfaceTemp ?? null]);
}

function writeStress(ts, mac, value) {
  bufferWrite('prana_stress', ['ts', 'device_mac', 'value'], [ts, mac, value]);
}

function writeHrv(ts, mac, value, hrvType) {
  bufferWrite('prana_hrv', ['ts', 'device_mac', 'value', 'hrv_type'], [ts, mac, value, hrvType ?? null]);
}

function writeRespiration(ts, mac, value) {
  bufferWrite('prana_respiration', ['ts', 'device_mac', 'value'], [ts, mac, value]);
}

function writeGlucose(ts, mac, value, unit) {
  bufferWrite('prana_glucose', ['ts', 'device_mac', 'value', 'unit'], [ts, mac, value, unit || null]);
}

function writeSteps(ts, mac, total, distanceKm, caloriesKcal) {
  bufferWrite('prana_steps', ['ts', 'device_mac', 'total', 'distance_km', 'calories_kcal'], [ts, mac, total, distanceKm ?? null, caloriesKcal ?? null]);
}

// ── Event Writers (buffered) ────────────────────────────────────────────────

function writeSleep(p) {
  bufferWrite('prana_sleep',
    ['ts', 'device_mac', 'date', 'deep_min', 'light_min', 'rem_min', 'total_min', 'quality', 'awake_count', 'sleep_down', 'sleep_up', 'sleep_line'],
    [new Date(p.ts), p.device_mac, p.date ?? null, p.deep_min ?? null, p.light_min ?? null, p.rem_min ?? null, p.total_min ?? null, p.quality ?? null, p.awake_count ?? null, p.sleep_down ? new Date(p.sleep_down) : null, p.sleep_up ? new Date(p.sleep_up) : null, p.sleep_line ?? null]
  );
}

function writeRecovery(p) {
  bufferWrite('prana_recovery',
    ['ts', 'device_mac', 'recovery_score', 'label', 'emotion', 'illness_risk_pct', 'sleep_debt_hrs', 'hrv_score', 'rhr_score', 'sleep_score'],
    [new Date(p.ts), p.device_mac, p.recovery_score ?? null, p.label ?? null, p.emotion ?? null, p.illness_risk_pct ?? null, p.sleep_debt_hrs ?? null, p.hrv_score ?? null, p.rhr_score ?? null, p.sleep_score ?? null]
  );
}

function writeAlert(p) {
  bufferWrite('prana_alerts',
    ['ts', 'device_mac', 'alert_type', 'severity', 'title', 'detail', 'value', 'threshold'],
    [new Date(p.ts), p.device_mac, p.alert_type ?? null, p.severity ?? null, p.title ?? null, p.detail ?? null, p.value ?? null, p.threshold ?? null]
  );
}

function writeStatus(p) {
  bufferWrite('prana_device_status',
    ['ts', 'device_mac', 'device_name', 'status', 'battery', 'rssi'],
    [new Date(p.ts), p.device_mac, p.device_name ?? null, p.status ?? null, p.battery ?? null, p.rssi ?? null]
  );
}

// ── Read query (returns rows) ────────────────────────────────────────────────

async function query(sql, values = []) {
  const client = await getClient();
  const result = await client.query(sql, values);
  resetIdleTimer();
  return result.rows;
}

// ── Unhandled — direct write, capped at 500 per msg_type ────────────────────

const unhandledCounts = new Map();   // msg_type → count
const UNHANDLED_CAP   = 500;

async function writeUnhandled({ ts, device_mac, topic, msg_type, reason, raw_payload }) {
  const key  = msg_type || '__none__';
  const cnt  = (unhandledCounts.get(key) || 0) + 1;
  unhandledCounts.set(key, cnt);

  if (cnt > UNHANDLED_CAP) {
    if (cnt === UNHANDLED_CAP + 1) {
      logger.warn(`Unhandled cap reached for type "${key}" — suppressing further writes`);
    }
    return;   // silently drop after 500 per type
  }

  try {
    await run(
      `INSERT INTO prana_unhandled (ts, device_mac, topic, msg_type, reason, raw_payload) VALUES ($1,$2,$3,$4,$5,$6)`,
      [ts || new Date(), device_mac || 'UNKNOWN', topic || null, msg_type || null, reason || null, raw_payload ? String(raw_payload) : null]
    );
  } catch (err) {
    logger.error('Failed to write to prana_unhandled', { error: err.message });
  }
}

module.exports = {
  connect, close, flush, query,
  writeHeartRate, writeSpo2, writeBloodPressure, writeTemperature,
  writeStress, writeHrv, writeRespiration, writeGlucose, writeSteps,
  writeSleep, writeRecovery, writeAlert, writeStatus,
  writeUnhandled,
};
