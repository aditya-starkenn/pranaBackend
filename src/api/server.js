const http    = require('http');
const express = require('express');
const { Server: SocketIO } = require('socket.io');
const qdb     = require('../db/questdb');
const logger  = require('../utils/logger');

const PORT = parseInt(process.env.API_PORT) || 3004;

let io = null;

// ── Table definitions for querying ──────────────────────────────────────────

const VITAL_TABLES = [
  { table: 'prana_heart_rate',      type: 'heart_rate',      cols: 'ts, value' },
  { table: 'prana_spo2',            type: 'spo2',            cols: 'ts, value' },
  { table: 'prana_blood_pressure',  type: 'blood_pressure',  cols: 'ts, systolic, diastolic' },
  { table: 'prana_temperature',     type: 'temperature',     cols: 'ts, body_temp, surface_temp' },
  { table: 'prana_stress',          type: 'stress',          cols: 'ts, value' },
  { table: 'prana_hrv',             type: 'hrv',             cols: 'ts, value, hrv_type' },
  { table: 'prana_respiration',     type: 'respiration',     cols: 'ts, value' },
  { table: 'prana_glucose',         type: 'glucose',         cols: 'ts, value, unit' },
  { table: 'prana_steps',           type: 'steps',           cols: 'ts, total, distance_km, calories_kcal' },
  { table: 'prana_sleep',           type: 'sleep',           cols: 'ts, date, deep_min, light_min, rem_min, total_min, quality, awake_count, sleep_down, sleep_up' },
  { table: 'prana_recovery',        type: 'recovery',        cols: 'ts, recovery_score, label, emotion, illness_risk_pct, sleep_debt_hrs, hrv_score, rhr_score, sleep_score' },
  { table: 'prana_alerts',          type: 'alert',           cols: 'ts, alert_type, severity, title, detail, value, threshold' },
  { table: 'prana_device_status',   type: 'status',          cols: 'ts, device_name, status, battery, rssi' },
];

// ── Normalize MAC format (accept underscores or colons) ─────────────────────

function normalizeMac(deviceId) {
  // BC_FD_D7_7F_E6_89 → BC:FD:D7:7F:E6:89
  if (deviceId.includes('_') && !deviceId.includes(':')) {
    return deviceId.replace(/_/g, ':');
  }
  return deviceId;
}

// ── Express app ─────────────────────────────────────────────────────────────

function buildApp() {
  const app = express();
  app.use(express.json());

  // GET /api/vitals/:deviceId?start=<epoch_ms>&end=<epoch_ms>&type=heart_rate&limit=500
  app.get('/api/vitals/:deviceId', async (req, res) => {
    try {
      const mac = normalizeMac(req.params.deviceId);

      const now   = Date.now();
      const start = req.query.start ? new Date(Number(req.query.start)) : new Date(now - 86400_000);
      const end   = req.query.end   ? new Date(Number(req.query.end))   : new Date(now);

      if (isNaN(start.getTime()) || isNaN(end.getTime())) {
        return res.status(400).json({ error: 'Invalid start/end — provide epoch milliseconds' });
      }

      // Optional filters
      const typeFilter = req.query.type || null;          // e.g. "heart_rate" or "heart_rate,spo2"
      const limit      = req.query.limit ? parseInt(req.query.limit) : null;  // per-type row cap

      const requestedTypes = typeFilter ? typeFilter.split(',').map((t) => t.trim()) : null;

      const tables = requestedTypes
        ? VITAL_TABLES.filter(({ type }) => requestedTypes.includes(type))
        : VITAL_TABLES;

      const data = {};
      const queries = tables.map(async ({ table, type, cols }) => {
        try {
          const limitClause = limit ? ` LIMIT ${Number(limit)}` : '';
          const rows = await qdb.query(
            `SELECT ${cols} FROM ${table} WHERE device_mac = $1 AND ts >= $2 AND ts <= $3 ORDER BY ts ASC${limitClause}`,
            [mac, start, end]
          );
          if (rows.length > 0) data[type] = rows;
        } catch {
          // table may not exist — skip silently
        }
      });

      await Promise.all(queries);

      res.json({
        device_mac: mac,
        start: start.toISOString(),
        end:   end.toISOString(),
        data,
      });
    } catch (err) {
      logger.error('API error', { error: err.message });
      res.status(500).json({ error: 'Internal server error' });
    }
  });

  // GET /api/devices — all distinct devices with last-seen data
  app.get('/api/devices', async (_req, res) => {
    try {
      // Collect distinct device_mac + max(ts) from every table
      const perTable = VITAL_TABLES.map(async ({ table, type }) => {
        try {
          const rows = await qdb.query(
            `SELECT device_mac, max(ts) AS last_ts FROM ${table} GROUP BY device_mac`
          );
          return rows.map((r) => ({ ...r, type, table }));
        } catch {
          return [];   // table may not exist
        }
      });

      const allRows = (await Promise.all(perTable)).flat();

      // Build per-device summary: latest ts across all tables + which types have data
      const deviceMap = new Map();
      for (const row of allRows) {
        const mac = row.device_mac;
        if (!deviceMap.has(mac)) {
          deviceMap.set(mac, { device_mac: mac, last_seen: row.last_ts, available_types: [] });
        }
        const entry = deviceMap.get(mac);
        entry.available_types.push({ type: row.type, last_ts: row.last_ts });
        if (new Date(row.last_ts) > new Date(entry.last_seen)) {
          entry.last_seen = row.last_ts;
        }
      }

      // Fetch the most recent record per device from their latest type
      const devices = [];
      for (const dev of deviceMap.values()) {
        // Sort available_types by last_ts desc to find the freshest
        dev.available_types.sort((a, b) => new Date(b.last_ts) - new Date(a.last_ts));

        // Fetch the single latest row from the freshest table
        const freshest = dev.available_types[0];
        const tableDef = VITAL_TABLES.find((t) => t.type === freshest.type);
        let last_data = null;
        if (tableDef) {
          try {
            const rows = await qdb.query(
              `SELECT '${tableDef.type}' AS type, ${tableDef.cols} FROM ${tableDef.table} WHERE device_mac = $1 ORDER BY ts DESC LIMIT 1`,
              [dev.device_mac]
            );
            if (rows.length > 0) last_data = rows[0];
          } catch { /* skip */ }
        }

        devices.push({
          device_mac: dev.device_mac,
          last_seen: dev.last_seen,
          available_types: dev.available_types.map((t) => t.type),
          last_data,
        });
      }

      // Sort devices by last_seen desc
      devices.sort((a, b) => new Date(b.last_seen) - new Date(a.last_seen));

      res.json({ devices });
    } catch (err) {
      logger.error('API error /devices', { error: err.message });
      res.status(500).json({ error: 'Internal server error' });
    }
  });

  // Health check
  app.get('/health', (_req, res) => res.json({ status: 'ok' }));

  return app;
}

// ── Socket.IO setup ─────────────────────────────────────────────────────────

function setupSocket(server, emitter) {
  io = new SocketIO(server, {
    cors: { origin: '*' },
    path: '/socket.io',
  });

  io.on('connection', (socket) => {
    logger.info('Socket client connected', { id: socket.id });

    // Client subscribes to a device:  socket.emit('subscribe', { deviceId: 'BC:FD:D7:7F:E6:89' })
    socket.on('subscribe', ({ deviceId }) => {
      if (!deviceId) return;
      const mac = normalizeMac(deviceId);
      const room = `prana:${mac}`;
      socket.join(room);
      logger.info('Socket subscribed', { id: socket.id, room });
    });

    socket.on('unsubscribe', ({ deviceId }) => {
      if (!deviceId) return;
      const mac = normalizeMac(deviceId);
      socket.leave(`prana:${mac}`);
    });

    socket.on('disconnect', () => {
      logger.info('Socket client disconnected', { id: socket.id });
    });
  });

  // Listen to messageProcessor events and broadcast to device rooms
  emitter.on('data', (entry) => {
    const room = `prana:${entry.device_mac}`;
    io.to(room).emit('prana', entry);
  });
}

// ── Start server ────────────────────────────────────────────────────────────

function start(emitter) {
  return new Promise((resolve) => {
    const app    = buildApp();
    const server = http.createServer(app);
    setupSocket(server, emitter);

    server.listen(PORT, () => {
      logger.info(`API + Socket.IO server running on port ${PORT}`);
      resolve(server);
    });
  });
}

function stop(server) {
  return new Promise((resolve) => {
    if (io) io.close();
    if (server) server.close(resolve);
    else resolve();
  });
}

module.exports = { start, stop };
