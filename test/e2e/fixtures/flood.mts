// A bot instance for the REST tests in test/e2e (Go): it registers, then on
// SIGUSR2 sends COUNT messages to CHANNEL through dgw's REST proxy with
// bot.rest, all at once, and prints "done <statuses as JSON>".
import { connect } from '../../../core/typescript/src/index.ts';

const env = process.env;
const bot = await connect({
  amqpUrl: env.AMQP_URL ?? '',
  ...(env.BOT_KEY ? { botKey: env.BOT_KEY } : { token: env.BOT_TOKEN ?? '', joinKey: env.JOIN_KEY ?? '' }),
  namespace: env.NAMESPACE ?? 'dgw',
  service: env.SERVICE ?? '',
  intents: [],
  connectTimeoutMs: 30_000,
});
process.on('SIGUSR2', () => {
  const count = Number(env.COUNT ?? '10');
  const sends = Array.from({ length: count }, async (_, i) => {
    const res = await bot.rest('POST', `/channels/${env.CHANNEL ?? '1'}/messages`, { content: `${env.LABEL} ${i}` });
    await res.body?.cancel();
    return res.status;
  });
  void Promise.all(sends).then(async (statuses) => {
    console.log(`done ${JSON.stringify(statuses)}`);
    await bot.close();
    process.exit(0);
  });
});
// Only now: the handler must be in place before the test sends SIGUSR2.
console.log('ready');
