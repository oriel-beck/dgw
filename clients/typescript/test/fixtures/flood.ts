// A bot instance for the REST tests in test/e2e (Go): it registers, then on
// SIGUSR2 sends COUNT messages to CHANNEL through dgw's REST proxy with
// bot.rest (@discordjs/rest), all at once, and prints "done <statuses as
// JSON>".
import { DiscordAPIError, HTTPError } from '@discordjs/rest';
import { Routes } from 'discord-api-types/v10';
import { connect } from '../../src/index.ts';

const env = process.env;
const bot = await connect({
  ...(env.DGW_URL ? { url: env.DGW_URL } : { amqpUrl: env.AMQP_URL ?? '' }),
  ...(env.BOT_KEY ? { botKey: env.BOT_KEY } : { token: env.BOT_TOKEN ?? '', joinKey: env.JOIN_KEY ?? '' }),
  namespace: env.NAMESPACE ?? 'dgw',
  service: env.SERVICE ?? '',
  intents: [],
  connectTimeoutMs: 30_000,
});
const rest = bot.rest;
process.on('SIGUSR2', () => {
  const count = Number(env.COUNT ?? '10');
  const sends = Array.from({ length: count }, async (_, i) => {
    try {
      await rest.post(Routes.channelMessages(env.CHANNEL ?? '1'), { body: { content: `${env.LABEL} ${i}` } });
      return 200;
    } catch (err) {
      if (err instanceof DiscordAPIError || err instanceof HTTPError) return err.status;
      throw err;
    }
  });
  void Promise.all(sends).then(async (statuses) => {
    console.log(`done ${JSON.stringify(statuses)}`);
    await bot.close();
    process.exit(0);
  });
});
// Only now: the handler must be in place before the test sends SIGUSR2.
console.log('ready');
