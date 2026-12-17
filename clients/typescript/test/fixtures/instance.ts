// A bot instance for the end-to-end tests in test/e2e (Go). It reports every
// event to SINK_URL and waits for the answer before acknowledging, so the
// sink sees events in the order they were handled.
import { setTimeout as sleep } from 'node:timers/promises';
import { connect } from '../../src/index.ts';

const env = process.env;
const label = env.LABEL ?? 'instance';
const bot = await connect({
  amqpUrl: env.AMQP_URL ?? '',
  namespace: env.NAMESPACE ?? 'dgw',
  service: env.SERVICE ?? '',
  intents: (env.INTENTS ?? '').split(',').filter(Boolean),
  ...(env.EVENTS ? { events: env.EVENTS.split(',') } : {}),
  partitions: Number(env.PARTITIONS ?? '1'),
  connectTimeoutMs: 30_000,
});
const delay = Number(env.HANDLER_DELAY_MS ?? '0');
bot.on('*', async (data, meta) => {
  await fetch(env.SINK_URL ?? '', {
    method: 'POST',
    body: JSON.stringify({ instance: label, service: bot.service, name: meta.name, messageId: meta.messageId, data }),
  });
  if (delay > 0) await sleep(delay);
});
bot.onError((err) => console.error(`${label}: ${err.message}`));
console.log(`ready ${JSON.stringify(bot.queues)} ${bot.status}`);

process.on('SIGTERM', () => {
  void bot.close().then(() => process.exit(0));
});
