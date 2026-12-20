// Conformance adapter for @dgw/client, driven by test/conformance.
import { connect, DgwError } from '../../../core/typescript/src/index.ts';

const env = process.env;
const scenario = env.DGW_SCENARIO ?? 'listen';
const label = env.LABEL ?? 'conf';

function connectOpts() {
  return {
    amqpUrl: env.AMQP_URL ?? '',
    ...(env.BOT_KEY ? { botKey: env.BOT_KEY } : { token: env.BOT_TOKEN ?? '', joinKey: env.JOIN_KEY ?? '' }),
    namespace: env.NAMESPACE ?? 'dgw',
    service: env.SERVICE ?? 'conf',
    intents: (env.INTENTS ?? '').split(',').filter(Boolean),
    partitions: Number(env.PARTITIONS ?? '1'),
    connectTimeoutMs: 20_000,
  };
}

if (scenario === 'join-expect-error') {
  try {
    const bot = await connect(connectOpts());
    await bot.close();
    console.error('expected rejection, but connected');
    process.exit(1);
  } catch (err) {
    if (err instanceof DgwError) {
      console.log(`rejected ${err.code}`);
      process.exit(0);
    }
    console.error(err);
    process.exit(1);
  }
}

const bot = await connect(connectOpts());

if (scenario === 'commands') {
  await bot.setPresence({ status: 'online', activities: [], since: null, afk: false });
  await bot.close();
  process.exit(0);
}

if (scenario === 'rest-ratelimit') {
  const reqs = Array.from({ length: 8 }, async (_, i) => {
    const res = await bot.rest('POST', '/channels/12345/messages', { content: `burst-${i}` });
    if (!res.ok) throw new Error(`burst-${i}: ${res.status} ${await res.text()}`);
  });
  await Promise.all(reqs);
  await bot.close();
  process.exit(0);
}

// Default: listen and forward every handled event to SINK_URL.
bot.on('*', async (data, meta) => {
  await fetch(env.SINK_URL ?? '', {
    method: 'POST',
    body: JSON.stringify({
      instance: label,
      service: bot.service,
      name: meta.name,
      messageId: meta.messageId,
      shard: meta.shard,
      pos: meta.position ?? '',
      data,
    }),
  });
});
bot.onError((err) => console.error(`${label}: ${err.message}`));
console.log(`ready ${JSON.stringify(bot.queues)} ${bot.status}`);
if (env.PRINT_BOT_KEY) console.log(`botkey ${bot.botKey}`);

process.on('SIGTERM', () => {
  void bot.close().then(() => process.exit(0));
});
