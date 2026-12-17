// An echo bot on dgw: "!echo <text>" in any channel the bot can read gets
// <text> back as a reply. It needs only RabbitMQ's address: dgw hands it
// the REST proxy's URL and secret when it registers.
//
//   AMQP_URL=amqp://guest:guest@localhost:5672/ node examples/echo/echo.ts
//
// Reading message content needs the Message Content intent, enabled for
// the application in the Developer Portal (Bot > Privileged Gateway
// Intents).
import { connect } from '../../clients/typescript/src/index.ts';

const prefix = (process.env.ECHO_PREFIX ?? '!echo') + ' ';

const bot = await connect({
  amqpUrl: process.env.AMQP_URL ?? 'amqp://guest:guest@localhost:5672/',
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
