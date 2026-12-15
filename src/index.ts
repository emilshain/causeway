import { startApp } from './app.js';
import { loadConfig } from './config.js';

const cfg = loadConfig();
const app = await startApp(cfg);
console.log(`[causeway] OTLP/HTTP collector on http://${cfg.host}:${cfg.port}/v1/traces, console on http://${cfg.host}:${cfg.port}/`);

const shutdown = async () => {
  await app.stop();
  process.exit(0);
};
process.on('SIGINT', shutdown);
process.on('SIGTERM', shutdown);
