/**
 * Strip seconds/ms from timestamp — normalizes to 5-min slot.
 * "2026-03-21T16:30:45Z" → Date at 2026-03-21T16:30:00.000Z
 */
function normalizeTs(ts) {
  const d = ts instanceof Date ? new Date(ts) : new Date(ts);
  if (isNaN(d.getTime())) throw new Error(`Invalid timestamp: ${ts}`);
  d.setSeconds(0, 0);
  return d;
}

function parseTs(ts, fallback = new Date()) {
  if (!ts) return fallback;
  try { return normalizeTs(ts); }
  catch { return fallback; }
}

module.exports = { normalizeTs, parseTs };
