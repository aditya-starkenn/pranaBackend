const mqtt   = require('mqtt');
const logger = require('../utils/logger');

let client = null;

/**
 * Connect to broker and subscribe to prana/# wildcard.
 * Catches ALL device IDs dynamically — no pre-configuration needed.
 *
 * @param {function} onMessage  async (topic, payload) => void
 */
function connect(onMessage) {
  return new Promise((resolve, reject) => {
    const url      = process.env.MQTT_URL       || 'mqtt://localhost:1883';
    const clientId = process.env.MQTT_CLIENT_ID || 'prana-consumer';

    const opts = {
      clientId,
      clean: false,           // persistent session — broker queues while offline
      reconnectPeriod: 2000,
      connectTimeout: 10000,
      will: {                 // LWT — marks consumer as offline on crash
        topic:   'prana/system/consumer',
        payload: JSON.stringify({ status: 'offline', clientId }),
        qos: 1,
        retain: true,
      },
    };

    if (process.env.MQTT_USERNAME) opts.username = process.env.MQTT_USERNAME;
    if (process.env.MQTT_PASSWORD) opts.password = process.env.MQTT_PASSWORD;

    client = mqtt.connect(url, opts);

    client.on('connect', () => {
      logger.info('MQTT connected', { url, clientId });

      // prana/# catches prana/device123, prana/device123/sleep, etc.
      client.subscribe('prana/#', { qos: 1 }, (err) => {
        if (err) { logger.error('Subscribe failed', { error: err.message }); return reject(err); }
        logger.info('Subscribed to prana/#');
        resolve(client);
      });
    });

    client.on('message', async (topic, payload) => {
      try { await onMessage(topic, payload); }
      catch (err) { logger.error('Message handler crashed', { topic, error: err.message }); }
    });

    client.on('reconnect', () => logger.warn('MQTT reconnecting...'));
    client.on('offline',   () => logger.warn('MQTT offline'));
    client.on('error', (err) => logger.error('MQTT error', { error: err.message }));
  });
}

function disconnect() {
  return new Promise((resolve) => {
    if (client) client.end(false, {}, resolve);
    else resolve();
  });
}

module.exports = { connect, disconnect };
