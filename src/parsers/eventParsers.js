const { parseTs } = require('../utils/tsNormalize');

function parseSleep(raw, deviceId) {
  const msg = JSON.parse(raw.toString());
  const mac = msg.device_mac || deviceId;
  // Use sleep_up as event ts — that's when sleep data is known
  const ts  = parseTs(msg.sleep_up || msg.ts);
  return {
    device_mac:  mac,
    ts:          ts.getTime(),
    date:        msg.date        || null,
    deep_min:    msg.deep_min    ?? null,
    light_min:   msg.light_min   ?? null,
    rem_min:     msg.rem_min     ?? null,
    total_min:   msg.total_min   ?? null,
    quality:     msg.quality     ?? null,
    awake_count: msg.awake_count ?? null,
    sleep_down:  msg.sleep_down  ? new Date(msg.sleep_down) : null,
    sleep_up:    msg.sleep_up    ? new Date(msg.sleep_up)   : null,
    sleep_line:  msg.sleep_line  || null,
  };
}

function parseRecovery(raw, deviceId) {
  const msg = JSON.parse(raw.toString());
  const mac = msg.device_mac || deviceId;
  const ts  = parseTs(msg.ts);
  return {
    device_mac:       mac,
    ts:               ts.getTime(),
    recovery_score:   msg.recovery_score   ?? null,
    label:            msg.label            || null,
    emotion:          msg.emotion          || null,
    illness_risk_pct: msg.illness_risk_pct ?? null,
    sleep_debt_hrs:   msg.sleep_debt_hrs   ?? null,
    hrv_score:        msg.breakdown?.hrv_score   ?? null,
    rhr_score:        msg.breakdown?.rhr_score   ?? null,
    sleep_score:      msg.breakdown?.sleep_score ?? null,
  };
}

function parseAlert(raw, deviceId) {
  const msg = JSON.parse(raw.toString());
  const mac = msg.device_mac || deviceId;
  const ts  = parseTs(msg.ts);
  return {
    device_mac:  mac,
    ts:          ts.getTime(),
    alert_type:  msg.alert_type || null,
    severity:    msg.severity   || null,
    title:       msg.title      || null,
    detail:      msg.detail     || null,
    value:       msg.value      ?? null,
    threshold:   msg.threshold  ?? null,
  };
}

function parseStatus(raw, deviceId) {
  const msg = JSON.parse(raw.toString());
  const mac = msg.device_mac || deviceId;
  const ts  = parseTs(msg.ts);
  return {
    device_mac:  mac,
    device_name: msg.device_name || '',
    ts:          ts.getTime(),
    status:      msg.status  || null,
    battery:     msg.battery ?? null,
    rssi:        msg.rssi    ?? null,
  };
}

module.exports = { parseSleep, parseRecovery, parseAlert, parseStatus };
