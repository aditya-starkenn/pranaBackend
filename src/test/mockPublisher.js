require('dotenv').config();
const mqtt = require('mqtt');

const BROKER    = process.env.MQTT_URL || 'mqtt://localhost:1883';
const DEVICE_ID = 'FA0237A7305B';
const DEVICE_MAC= 'FA:02:37:A7:30:5B';
const TOPIC     = `prana/${DEVICE_ID}`;

const args = process.argv.slice(2);

function now() {
  const d = new Date(); d.setSeconds(0,0); return d.toISOString();
}
function rnd(n) { return Math.floor(Math.random() * n); }

// ── Sample messages — one per type ───────────────────────────────────────────

const SAMPLES = {
  heart_rate:     { type: 'heart_rate',     device_mac: DEVICE_MAC, ts: now(), value: 72 + rnd(15) },
  spo2:           { type: 'spo2',           device_mac: DEVICE_MAC, ts: now(), value: 97 + rnd(3) },
  blood_pressure: { type: 'blood_pressure', device_mac: DEVICE_MAC, ts: now(), systolic: 115 + rnd(15), diastolic: 75 + rnd(10) },
  temperature:    { type: 'temperature',    device_mac: DEVICE_MAC, ts: now(), body: 36.3 + Math.random() * 0.8, surface: 33.0 + Math.random() * 0.5 },
  stress:         { type: 'stress',         device_mac: DEVICE_MAC, ts: now(), value: 30 + rnd(50) },
  hrv:            { type: 'hrv',            device_mac: DEVICE_MAC, ts: now(), value: 55 + rnd(30), hrv_type: 0 },
  respiration:    { type: 'respiration',    device_mac: DEVICE_MAC, ts: now(), value: 14 + rnd(6) },
  glucose:        { type: 'glucose',        device_mac: DEVICE_MAC, ts: now(), value: 4.8 + Math.random() * 2, unit: 'mmol_L' },
  steps:          { type: 'steps',          device_mac: DEVICE_MAC, ts: now(), total: rnd(10000), distance_km: +(Math.random()*7).toFixed(2), calories_kcal: +(Math.random()*500).toFixed(1) },
  sleep: {
    type: 'sleep', device_mac: DEVICE_MAC, ts: '2026-03-28T06:48:00Z',
    date: '2026-03-27', deep_min: 66, light_min: 253, rem_min: 30, total_min: 349,
    quality: 3, awake_count: 2, sleep_down: '2026-03-27T23:15:00', sleep_up: '2026-03-28T06:48:00',
    sleep_line: '1121112211221122112211001122112211',
  },
  recovery: {
    type: 'recovery', device_mac: DEVICE_MAC, ts: now(),
    recovery_score: 75 + rnd(20), label: 'Well Recovered', emotion: 'calm',
    illness_risk_pct: +(Math.random()*30).toFixed(1), sleep_debt_hrs: +(Math.random()*3).toFixed(1),
    breakdown: { hrv_score: 80 + rnd(15), rhr_score: 70 + rnd(20), sleep_score: 75 + rnd(20) },
  },
  alert: {
    type: 'alert', device_mac: DEVICE_MAC, ts: now(),
    alert_type: 'high_hr', severity: 'warning',
    title: 'Elevated heart rate', detail: 'HR above 110 bpm for 10 minutes',
    value: 112, threshold: 100,
  },
  status: { type: 'status', device_mac: DEVICE_MAC, ts: now(), status: 'connected', battery: 71, rssi: -52 },

  // ── Invalid messages — for testing prana_unhandled ──────────────────────────
  invalid_no_type:     { device_mac: DEVICE_MAC, ts: now(), value: 99 },
  invalid_unknown_type:{ type: 'ecg_reading', device_mac: DEVICE_MAC, ts: now(), value: 0.8 },
  invalid_missing_field:{ type: 'blood_pressure', device_mac: DEVICE_MAC, ts: now(), systolic: 120 }, // missing diastolic
};

const client = mqtt.connect(BROKER, { clientId: 'prana-test-publisher' });

client.on('connect', () => {
  console.log(`✅ Connected → ${BROKER}`);
  console.log(`📱 Device: ${DEVICE_ID} | Topic: ${TOPIC}\n`);

  if (args.includes('--all')) {
    // Publish all valid types one by one
    const valid = ['heart_rate','spo2','blood_pressure','temperature','stress','hrv','respiration','glucose','steps','sleep','recovery','alert','status'];
    valid.forEach((t, i) => setTimeout(() => pub(SAMPLES[t], t), i * 300));
    setTimeout(() => client.end(), valid.length * 300 + 1000);

  } else if (args.includes('--invalid')) {
    // Publish invalid messages — should all land in prana_unhandled
    ['invalid_no_type','invalid_unknown_type','invalid_missing_field'].forEach((t, i) => {
      setTimeout(() => pub(SAMPLES[t], t), i * 300);
    });
    setTimeout(() => client.end(), 2000);

  } else if (args[0] && SAMPLES[args[0]]) {
    // Publish a specific type: node mockPublisher.js heart_rate
    pub(SAMPLES[args[0]], args[0]);
    setTimeout(() => client.end(), 1000);

  } else {
    // Default: publish heart_rate
    pub(SAMPLES.heart_rate, 'heart_rate');
    setTimeout(() => client.end(), 1000);
  }
});

function pub(payload, label) {
  client.publish(TOPIC, JSON.stringify(payload, null, 2), { qos: 1 }, (err) => {
    if (err) console.error(`❌ [${label}]: ${err.message}`);
    else     console.log(`📤 [${label}] → ${TOPIC}`);
  });
}

client.on('error', (err) => console.error('MQTT error:', err.message));
