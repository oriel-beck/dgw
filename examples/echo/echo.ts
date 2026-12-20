// An echo bot on dgw: "!echo <text>" in any channel the bot can read gets
// <text> back as a reply. It needs dgw's bootstrap address (dgw join-info
// prints it) and the bot key:
//
//   AMQP_URL=amqp://dgw-bootstrap:<password>@localhost:5672/dgw-bootstrap \
//   DGW_BOT_KEY=<bot key> node examples/echo/echo.ts
//
// The first time, before dgw runs the bot, give it the bot token and the
// join key instead (DISCORD_TOKEN=... JOIN_KEY=...): dgw starts the bot and
// keeps the token. Then `dgw bot-key` prints the key; use DGW_BOT_KEY from
// then on and remove the token from the bot's environment.
//
// Reading message content needs the Message Content intent, enabled for
// the application in the Developer Portal (Bot > Privileged Gateway
// Intents).
import { connect } from '../../core/typescript/src/index.ts';

function required(name: string): string {
  const v = process.env[name];
  if (!v) {
    console.error(`${name} is required (or DGW_BOT_KEY); see the top of echo.ts`);
    process.exit(2);
  }
  return v;
}

const prefix = (process.env.ECHO_PREFIX ?? '!echo') + ' ';

const auth = process.env.DGW_BOT_KEY
  ? { botKey: process.env.DGW_BOT_KEY }
  : { token: required('DISCORD_TOKEN'), joinKey: required('JOIN_KEY') };

const bot = await connect({
  amqpUrl: required('AMQP_URL'),
  ...auth,
  namespace: process.env.NAMESPACE ?? 'dgw',
  service: process.env.SERVICE ?? 'echo',
  intents: ['GUILDS', 'GUILD_MESSAGES', 'DIRECT_MESSAGES', 'MESSAGE_CONTENT'],
  events: ['MESSAGE_CREATE'],
  logger: {
    info: (msg, fields) => console.log(msg, fields ?? ''),
    warn: (msg, fields) => console.warn(msg, fields ?? ''),
  },
});

bot.on('MESSAGE_CREATE', async (message) => {
  if (message.author.bot || !message.content.startsWith(prefix)) return;
  const text = message.content.slice(prefix.length).trim();
  if (!text) return;
  const res = await bot.rest('POST', `/channels/${message.channel_id}/messages`, {
    content: text.slice(0, 2000),
    message_reference: { message_id: message.id, fail_if_not_exists: false },
    allowed_mentions: { parse: [] },
  });
  if (!res.ok) throw new Error(`reply failed: ${res.status} ${await res.text()}`);
});
bot.onError((err) => console.error('echo:', err.message));

console.log(`echo bot ready (${bot.status}); say "${prefix}hello"`);
if (!process.env.DGW_BOT_KEY) {
  console.log('joined with the token: run `dgw bot-key` and start the bot with DGW_BOT_KEY from now on');
}
if (bot.status !== 'active') {
  console.log(`waiting for intents: ${bot.lastReply?.missingIntents.join(', ')}`);
}

for (const sig of ['SIGINT', 'SIGTERM'] as const) {
  process.on(sig, () => {
    void bot.close().then(() => process.exit(0));
  });
}
