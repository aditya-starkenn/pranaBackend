/**
 * Parse MQTT topic — extract deviceId only.
 * Type routing is now done via the `type` field inside the payload.
 *
 * Valid topics:
 *   prana/{deviceId}        ← all messages land here
 *   prana/system/*          ← ignored (LWT, consumer heartbeat)
 */
function routeTopic(topic) {
  const clean = topic.startsWith('/') ? topic.slice(1) : topic;
  const parts  = clean.split('/');

  if (parts[0] !== 'prana' || !parts[1]) return null;
  if (parts[1] === 'system') return null;

  return { deviceId: parts[1], subType: parts[2] || null };
}

module.exports = { routeTopic };
