const { parseTs } = require('../utils/tsNormalize');

/**
 * Parse raw MQTT vitals payload.
 * Handles both single bundle and bulk array.
 *
 * @param   {Buffer} raw
 * @param   {string} deviceId  — from topic (fallback if bundle has no device_mac)
 * @returns {Array<object>}    — always an array of parsed bundles
 */
function parseVitalsPayload(raw, deviceId) {
  const data = JSON.parse(raw.toString());
  const messages = Array.isArray(data) ? data : [data];
  return messages.map((msg) => parseBundle(msg, deviceId));
}

function parseBundle(msg, deviceId) {
  const ts     = parseTs(msg.ts || msg.timestamp);
  const syncTs = parseTs(msg.sync_ts, ts);
  const mac    = msg.device_mac || deviceId;

  const parsed = {
    device_mac:  mac,
    device_name: msg.device_name || '',
    ts:          ts.getTime(),        // epoch ms — QuestDB ILP input
    sync_ts:     syncTs,
    battery:     msg.battery ?? null,
    derived:     parseDerived(msg.derived),
  };

  const v = msg.vitals || {};

  if (v.heart_rate)       parsed.hr          = { avg: v.heart_rate.avg ?? null,       raw: v.heart_rate.raw ?? null };
  if (v.spo2)             parsed.spo2        = { avg: v.spo2.avg ?? null,              raw: v.spo2.raw ?? null, hypoxia_time: v.spo2.hypoxia_time ?? null, cardiac_load: v.spo2.cardiac_load ?? null };
  if (v.blood_pressure)   parsed.bp          = { systolic: v.blood_pressure.systolic ?? null, diastolic: v.blood_pressure.diastolic ?? null };
  if (v.temperature)      parsed.temperature = { body: v.temperature.body ?? null,    surface: v.temperature.surface ?? null };
  if (v.stress)           parsed.stress      = { value: v.stress.value ?? null };
  if (v.hrv)              parsed.hrv         = { value: v.hrv.value ?? null,           hrv_type: v.hrv.hrv_type ?? 0 };
  if (v.respiration_rate) parsed.respiration = { avg: v.respiration_rate.avg ?? null,  raw: v.respiration_rate.raw ?? null };
  if (v.glucose)          parsed.glucose     = { value: v.glucose.value ?? null,       unit: v.glucose.unit || 'mmol_L' };
  if (v.steps)            parsed.steps       = { total: v.steps.total ?? null,         distance_km: v.steps.distance_km ?? null, calories_kcal: v.steps.calories_kcal ?? null };

  // Unknown vitals go to prana_vitals_ext sidecar
  const knownVitals = ['heart_rate','spo2','blood_pressure','temperature','stress','hrv','respiration_rate','glucose','steps'];
  parsed.ext = [];
  for (const [key, val] of Object.entries(v)) {
    if (!knownVitals.includes(key) && val != null) {
      // Try to extract a numeric value from unknown vitals
      const value = typeof val === 'number' ? val : (val.value ?? val.avg ?? null);
      const unit  = val.unit || null;
      if (value !== null) {
        parsed.ext.push({ vital_name: key, value, unit });
      }
    }
  }

  return parsed;
}

function parseDerived(d) {
  if (!d) return null;
  return {
    recovery_score:   d.recovery_score   ?? null,
    emotion:          d.emotion          || null,
    illness_risk_pct: d.illness_risk_pct ?? null,
    sleep_debt_hrs:   d.sleep_debt_hrs   ?? null,
  };
}

module.exports = { parseVitalsPayload };
