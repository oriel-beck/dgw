// A minimal discord.js bot attached to dgw: "!ping" gets "pong" back.
//
// Run with (Node.js >= 22.18 runs TypeScript directly):
//
//   AMQP_URL=amqp://dgw-bootstrap:<password>@localhost:5672/dgw-bootstrap \
//   DGW_BOT_KEY=<bot key> node index.ts
//
// Or pass DISCORD_TOKEN and JOIN_KEY on every run. The client uses the
// bot key from the register reply for later requests.
import { Client, Events, GatewayIntentBits } from 'discord.js';
import { attachDgw } from '@dgw/discord.js';

function required(name: string): string {
  const v = process.env[name];
  if (!v) {
    console.error(`${name} is required`);
    process.exit(2);
  }
  return v;
}

const client = new Client({
  intents: [
    GatewayIntentBits.Guilds,
    GatewayIntentBits.GuildMessages,
    GatewayIntentBits.MessageContent,
  ],
});

client.once(Events.ClientReady, (c) => {
  console.log(`ready as ${c.user.tag} (guilds=${c.guilds.cache.size}); say "!ping"`);
});

client.on(Events.MessageCreate, async (msg) => {
  if (msg.author.bot || msg.content !== '!ping') return;
  await msg.reply('pong');
});

const auth = process.env.DGW_BOT_KEY
  ? { botKey: process.env.DGW_BOT_KEY }
  : { token: required('DISCORD_TOKEN'), joinKey: required('JOIN_KEY') };

const attached = await attachDgw(client, {
  amqpUrl: required('AMQP_URL'),
  ...auth,
  namespace: process.env.NAMESPACE ?? 'dgw',
  service: process.env.SERVICE ?? 'discordjs-example',
  events: ['MESSAGE_CREATE'],
});

for (const sig of ['SIGINT', 'SIGTERM'] as const) {
  process.on(sig, () => {
    void attached.close().then(() => process.exit(0));
  });
}
