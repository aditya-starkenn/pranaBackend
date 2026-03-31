require('dotenv').config();

const mqttClient                          = require('./mqtt/client');
const qdb                                 = require('./db/questdb');
const { handleMessage, getStats, emitter } = require('./processors/messageProcessor');
const api                                 = require('./api/server');
const logger                              = require('./utils/logger');

let httpServer = null;

async function main() {
  logger.info('PRANA MQTT Consumer starting...');

  await qdb.connect();
  await mqttClient.connect(handleMessage);

  // Start HTTP + Socket.IO server (port 3004)
  httpServer = await api.start(emitter);

  logger.info('Consumer running — listening on prana/#');

  setInterval(() => logger.info('Periodic stats', getStats()), 60_000);
}

async function shutdown(signal) {
  logger.info(`Shutting down on ${signal}`);
  try {
    await mqttClient.disconnect();
    await api.stop(httpServer);
    await qdb.close();
    logger.info('Shutdown complete');
    process.exit(0);
  } catch (err) {
    logger.error('Shutdown error', { error: err.message });
    process.exit(1);
  }
}

process.on('SIGTERM', () => shutdown('SIGTERM'));
process.on('SIGINT',  () => shutdown('SIGINT'));
process.on('uncaughtException',  (err) => { logger.error('Uncaught exception', { error: err.message }); shutdown('uncaughtException'); });
process.on('unhandledRejection', (r)   => { logger.error('Unhandled rejection', { reason: String(r) }); });

main().catch((err) => { logger.error('Fatal startup error', { error: err.message }); process.exit(1); });
