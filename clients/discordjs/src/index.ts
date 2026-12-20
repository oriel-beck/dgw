import { Client, Events, GatewayIntentBits, Status } from 'discord.js';
import { connect, type Bot, type ConnectOptions } from '@dgw/client';

export interface AttachOptions extends Omit<ConnectOptions, 'intents'> {
  /** Override the intents derived from `client.options.intents`. */
  intents?: string[];
  /** Fetch `GET /dgw/v1/ready` on start-up to populate discord.js caches (default true). */
  loadReady?: boolean;
  /** Virtual shard index for `GET /dgw/v1/ready` (default 0). */
  shard?: number;
  /** Virtual shard count for `GET /dgw/v1/ready` (default 1). */
  shards?: number;
}

export interface AttachedClient {
  bot: Bot;
  close(): Promise<void>;
}

const INTENT_NAMES: Array<[number, string]> = [
  [GatewayIntentBits.Guilds, 'GUILDS'],
  [GatewayIntentBits.GuildMembers, 'GUILD_MEMBERS'],
  [GatewayIntentBits.GuildModeration, 'GUILD_MODERATION'],
  [GatewayIntentBits.GuildExpressions, 'GUILD_EMOJIS_AND_STICKERS'],
  [GatewayIntentBits.GuildIntegrations, 'GUILD_INTEGRATIONS'],
  [GatewayIntentBits.GuildWebhooks, 'GUILD_WEBHOOKS'],
  [GatewayIntentBits.GuildInvites, 'GUILD_INVITES'],
  [GatewayIntentBits.GuildVoiceStates, 'GUILD_VOICE_STATES'],
  [GatewayIntentBits.GuildPresences, 'GUILD_PRESENCES'],
  [GatewayIntentBits.GuildMessages, 'GUILD_MESSAGES'],
  [GatewayIntentBits.GuildMessageReactions, 'GUILD_MESSAGE_REACTIONS'],
  [GatewayIntentBits.GuildMessageTyping, 'GUILD_MESSAGE_TYPING'],
  [GatewayIntentBits.DirectMessages, 'DIRECT_MESSAGES'],
  [GatewayIntentBits.DirectMessageReactions, 'DIRECT_MESSAGE_REACTIONS'],
  [GatewayIntentBits.DirectMessageTyping, 'DIRECT_MESSAGE_TYPING'],
  [GatewayIntentBits.MessageContent, 'MESSAGE_CONTENT'],
  [GatewayIntentBits.GuildScheduledEvents, 'GUILD_SCHEDULED_EVENTS'],
  [GatewayIntentBits.AutoModerationConfiguration, 'AUTO_MODERATION_CONFIGURATION'],
  [GatewayIntentBits.AutoModerationExecution, 'AUTO_MODERATION_EXECUTION'],
  [GatewayIntentBits.GuildMessagePolls, 'GUILD_MESSAGE_POLLS'],
  [GatewayIntentBits.DirectMessagePolls, 'DIRECT_MESSAGE_POLLS'],
];

/** Converts a discord.js intents bitfield into dgw intent names. */
export function intentNamesFromBitfield(bitfield: number): string[] {
  const out: string[] = [];
  for (const [bit, name] of INTENT_NAMES) {
    if ((bitfield & bit) !== 0) out.push(name);
  }
  return out;
}

/**
 * Attaches a discord.js `Client` to `dgw`:
 * - connects to RabbitMQ via `@dgw/client`
 * - points `client.rest` at dgw's rate-limited REST proxy
 * - loads `GET /dgw/v1/ready` into discord.js's caches
 * - feeds incoming RabbitMQ dispatches into `client.ws.handlePacket`
 */
export async function attachDgw(client: Client, opts: AttachOptions): Promise<AttachedClient> {
  const { loadReady = true, shard = 0, shards = 1, intents, ...restOpts } = opts;
  const derivedIntents = intents ?? intentNamesFromBitfield(client.options.intents.bitfield);

  const bot = await connect({ ...restOpts, intents: derivedIntents });

  // Point discord.js REST at dgw's REST proxy with the per-bot secret.
  const restUrl = bot.lastReply?.restUrl ?? '';
  const restSecret = bot.lastReply?.restSecret ?? '';
  if (restUrl && restSecret) {
    client.rest.options.api = restUrl.replace(/\/v10\/?$/, '');
    client.rest.setToken(restSecret);
  }

  const ws = client.ws as unknown as {
    status: number;
    handlePacket(packet: { t: string; d: unknown }, shard: { id: number; checkReady(): void }): void;
  };
  const fakeShard = { id: shard, checkReady() {} };

  if (loadReady && restUrl && restSecret) {
    const readyUrl = `${restUrl.replace(/\/api\/v10\/?$/, '')}/dgw/v1/ready?shard=${shard}&shards=${shards}`;
    const res = await fetch(readyUrl, { headers: { Authorization: `Bot ${restSecret}` } });
    if (res.ok) {
      const text = await res.text();
      for (const line of text.split('\n')) {
        const trimmed = line.trim();
        if (!trimmed) continue;
        const pkt = JSON.parse(trimmed) as { t: string; d: unknown };
        ws.handlePacket(pkt, fakeShard);
      }
    }
  }

  ws.status = Status.Ready;
  (client as unknown as { readyTimestamp: number }).readyTimestamp = Date.now();

  bot.on('*', async (data, meta) => {
    const shardId = Number.parseInt(meta.shard?.split('/')[0] ?? String(shard), 10) || 0;
    ws.handlePacket({ t: meta.name, d: data }, { id: shardId, checkReady() {} });
  });

  client.emit(Events.ClientReady, client as Client<true>);

  return {
    bot,
    async close() {
      await bot.close();
      client.destroy();
    },
  };
}
