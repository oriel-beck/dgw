import { Client, Events, GatewayIntentBits } from 'discord.js';
import { attachDgw } from '../dist/index.js';

const env = process.env;
const client = new Client({
  intents: [GatewayIntentBits.Guilds, GatewayIntentBits.GuildMessages, GatewayIntentBits.MessageContent],
});

client.once(Events.ClientReady, (c) => {
  console.log(`ready guilds=${c.guilds.cache.size} user=${c.user.id}`);
});

client.on(Events.MessageCreate, async (msg) => {
  if (msg.content === '!ping' && msg.channel && 'send' in msg.channel) {
    await msg.channel.send('pong');
    console.log(`replied ${msg.id}`);
  }
});

const attached = await attachDgw(client, {
  amqpUrl: env.AMQP_URL ?? '',
  botKey: env.BOT_KEY ?? '',
  namespace: env.NAMESPACE ?? 'dgw',
  service: env.SERVICE ?? 'djs-echo',
});

process.on('SIGTERM', () => {
  void attached.close().then(() => process.exit(0));
});
