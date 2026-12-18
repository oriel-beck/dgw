// An echo bot on dgw: "!echo <text>" in any channel the bot can read gets
// <text> back as a reply. It needs dgw's bootstrap address (dgw join-info
// prints it), the join key and the bot token. dgw starts the bot when it
// registers, and hands it the REST proxy's URL and secret.
//
//   AMQP_URL=amqp://dgw-bootstrap:<password>@localhost:5672/dgw-bootstrap \
//   JOIN_KEY=<join key> DISCORD_TOKEN=<bot token> node examples/echo/echo.ts
//
// Reading message content needs the Message Content intent, enabled for
// the application in the Developer Portal (Bot > Privileged Gateway
// Intents).
import { connect } from '../../clients/typescript/src/index.ts';

function required(name: string): string {
  const v = process.env[name];
  if (!v) {
    console.error(`${name} is required; see the top of echo.ts`);
    process.exit(2);
  }
  return v;
}

const prefix = (process.env.ECHO_PREFIX ?? '!echo') + ' ';

const bot = await connect({
  amqpUrl: required('AMQP_URL'),
  token: required('DISCORD_TOKEN'),
  joinKey: required('JOIN_KEY'),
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
  await bot.rest.post(`/channels/${message.channel_id}/messages`, {
    body: {
      content: text.slice(0, 2000),
      message_reference: { message_id: message.id, fail_if_not_exists: false },
      allowed_mentions: { parse: [] },
    },
  });
});
bot.onError((err) => console.error('echo:', err.message));

console.log(`echo bot ready (${bot.status}); say "${prefix}hello"`);
if (bot.status !== 'active') {
  console.log(`waiting for intents: ${bot.lastReply?.missingIntents.join(', ')}`);
}

for (const sig of ['SIGINT', 'SIGTERM'] as const) {
  process.on(sig, () => {
    void bot.close().then(() => process.exit(0));
  });
}
