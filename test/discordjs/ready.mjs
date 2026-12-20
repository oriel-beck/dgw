// Loads dgw's GET /dgw/v1/ready into a discord.js client and prints what
// its caches hold, as JSON on stdout.
//
// The client never logs in and opens no socket. READY and GUILD_CREATE go
// through discord.js's own packet handlers (client.ws.handlePacket, which
// both handlers accept before the client is ready), the way its shard would
// deliver them. The shard is a stand-in with the one method the READY
// handler calls.
//
// Environment: READY_URL (the ready endpoint, with its query) and READY_AUTH
// (the Authorization header, "Bot <secret>").
import { Client } from 'discord.js';

const url = process.env.READY_URL;
const auth = process.env.READY_AUTH;
if (!url || !auth) {
  console.error('READY_URL and READY_AUTH are required');
  process.exit(2);
}

const res = await fetch(url, { headers: { Authorization: auth } });
const body = await res.text();
if (!res.ok) {
  console.error(`GET ${url.split('?')[0]}: HTTP ${res.status}: ${body}`);
  process.exit(1);
}
const lines = body.split('\n').filter((l) => l.trim() !== '').map((l) => JSON.parse(l));
if (lines.length === 0 || lines[0].t !== 'READY') {
  console.error('the first line is not READY');
  process.exit(1);
}

const client = new Client({ intents: [] });
const shard = { id: lines[0].d.shard[0], checkReady() {} };
for (const line of lines) {
  client.ws.handlePacket({ t: line.t, d: line.d }, shard);
}

const guilds = client.guilds.cache;
const perGuild = {};
let roles = 0;
for (const g of guilds.values()) {
  perGuild[g.id] = { available: g.available, channels: g.channels.cache.size, roles: g.roles.cache.size };
  roles += g.roles.cache.size;
}
console.log(JSON.stringify({
  user: client.user?.id ?? null,
  application: client.application?.id ?? null,
  guilds: guilds.size,
  available: guilds.filter((g) => g.available).size,
  channels: client.channels.cache.size,
  roles,
  perGuild,
}));
client.destroy();
