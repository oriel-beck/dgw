// A bot instance for the end-to-end tests in test/e2e (Go). It reports every
// event to SINK_URL and waits for the answer before acknowledging, so the
// sink sees events in the order they were handled.
import { setTimeout as sleep } from 'node:timers/promises';
import { connect } from '../../src/index.ts';

const env = process.env;
const label = env.LABEL ?? 'instance';
const bot = await connect({
  ...(env.DGW_URL ? { url: env.DGW_URL } : { amqpUrl: env.AMQP_URL ?? '' }),
  ...(env.BOT_KEY ? { botKey: env.BOT_KEY } : { token: env.BOT_TOKEN ?? '', joinKey: env.JOIN_KEY ?? '' }),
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
if (env.PRINT_BOT_KEY) console.log(`botkey ${bot.botKey}`);

process.on('SIGTERM', () => {
  void bot.close().then(() => process.exit(0));
});
// SIGUSR2: rotate the bot's broker login and print "rotated <username>".
process.on('SIGUSR2', () => {
  bot.rotateCredentials().then(
    () => console.log(`rotated ${bot.lastReply?.broker?.username ?? ''} ${bot.botKey}`),
    (err: Error) => console.log(`rotate failed ${err.message}`),
  );
});
