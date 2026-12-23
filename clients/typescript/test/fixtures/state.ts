// A bot instance for the guild state and command tests in test/e2e (Go). It
// keeps the guild state (cache: true) and answers lines on stdin:
//
//   state            -> state {"partitions":[...],"guilds":{id:{name,channels,roles,threads}}}
//   members <guild>  -> members {"count":n,"unique":n} (or error <message>)
//   snapshot <guild> -> snapshot <dgw's cached guild, as served>
import { createInterface } from 'node:readline';
import { connect } from '../../src/index.ts';

const env = process.env;
const label = env.LABEL ?? 'state';
const bot = await connect({
  ...(env.DGW_URL ? { url: env.DGW_URL } : { amqpUrl: env.AMQP_URL ?? '' }),
  ...(env.BOT_KEY ? { botKey: env.BOT_KEY } : { token: env.BOT_TOKEN ?? '', joinKey: env.JOIN_KEY ?? '' }),
  namespace: env.NAMESPACE ?? 'dgw',
  service: env.SERVICE ?? '',
  intents: (env.INTENTS ?? '').split(',').filter(Boolean),
  partitions: Number(env.PARTITIONS ?? '1'),
  cache: true,
  connectTimeoutMs: 30_000,
});
bot.onError((err) => console.error(`${label}: ${err.message}`));

const names = (m: ReadonlyMap<string, { name?: string | null }>) =>
  Object.fromEntries([...m].map(([id, o]) => [id, o.name ?? '']));

createInterface({ input: process.stdin }).on('line', (line) => {
  const [cmd, arg] = line.trim().split(/\s+/);
  void (async () => {
    try {
      switch (cmd) {
        case 'state': {
          await bot.syncGuilds();
          const guilds: Record<string, unknown> = {};
          for (const id of bot.guilds.ids()) {
            const g = bot.guilds.get(id)!;
            guilds[id] = { name: g.data.name, channels: names(g.channels), roles: names(g.roles), threads: names(g.threads) };
          }
          console.log(`state ${JSON.stringify({ partitions: bot.lastReply?.partitions ?? [], guilds })}`);
          break;
        }
        case 'snapshot': {
          // dgw's cached guild, as served (debugging).
          const t = bot.restTarget!;
          const res = await fetch(`${t.url.replace(/\/api\/v\d+$/, '')}/dgw/v1/guilds/${arg}`, {
            headers: { Authorization: `Bot ${t.token}` },
          });
          console.log(`snapshot ${await res.text()}`.trimEnd());
          break;
        }
                case 'members': {
          const r = await bot.requestMembers(arg ?? '');
          const unique = new Set(r.members.map((m) => m.user.id)).size;
          console.log(`members ${JSON.stringify({ count: r.members.length, unique })}`);
          break;
        }
      }
    } catch (err) {
      console.log(`error ${String(err)}`);
    }
  })();
});
console.log(`ready ${JSON.stringify(bot.queues)} ${bot.status}`);

process.on('SIGTERM', () => {
  void bot.close().then(() => process.exit(0));
});
