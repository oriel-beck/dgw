// A bot instance for the REST tests in test/e2e (Go): it registers, then on
// SIGUSR2 sends COUNT messages to CHANNEL through dgw's REST proxy, all at
// once, and prints "done <statuses as JSON>".
import { connect } from '../../src/index.ts';

const env = process.env;
const bot = await connect({
  amqpUrl: env.AMQP_URL ?? '',
  namespace: env.NAMESPACE ?? 'dgw',
  service: env.SERVICE ?? '',
  intents: [],
  connectTimeoutMs: 30_000,
});
const rest = bot.rest;
if (!rest) throw new Error('no REST proxy in the registration reply');
process.on('SIGUSR2', () => {
  const count = Number(env.COUNT ?? '10');
  const sends = Array.from({ length: count }, async (_, i) => {
    const res = await fetch(`${rest.url}/channels/${env.CHANNEL ?? '1'}/messages`, {
      method: 'POST',
      headers: { ...rest.headers, Authorization: `Bot ${rest.token}`, 'Content-Type': 'application/json' },
      body: JSON.stringify({ content: `${env.LABEL} ${i}` }),
      signal: AbortSignal.timeout(60_000),
    });
    await res.arrayBuffer();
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
