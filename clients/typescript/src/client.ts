import { randomUUID } from 'node:crypto';
import { setTimeout as sleep } from 'node:timers/promises';
import { REST } from '@discordjs/rest';
import type {
  APIGuildMember,
  GatewayDispatchPayload,
  GatewayGuildMembersChunkDispatchData,
  GatewayPresenceUpdateData,
} from 'discord-api-types/v10';
import { NotRunning, connectAmqp } from './amqp.ts';
import { RecentIds } from './dedupe.ts';
import { connectGateway } from './gateway.ts';
import { EXTRA_STATE_EVENTS, GuildState, STATE_EVENTS, guildPartition, type CachedGuild, type GuildSnapshot } from './state.ts';
import {
  PROTOCOL_VERSION,
  type Mode,
  type Ordering,
  type BotAuth,
  type QueueOptions,
  type RejectCode,
  type Reply,
  type Request,
  type ReshardResult,
} from './protocol.ts';
import type { Delivery, EventSource, Hooks, Subscription, Transport } from './transport.ts';

/** Event payloads by name, from discord-api-types. */
export type DispatchData = { [P in GatewayDispatchPayload as `${P['t']}`]: P['d'] };
export type EventName = keyof DispatchData;

export interface EventMeta {
  /** Event name, like MESSAGE_CREATE. */
  name: string;
  /** `<sessionId>:<seq>`; the same when an event is delivered again. */
  messageId: string;
  routingKey: string;
  /** `<shard id>/<shard count>`. */
  shard?: string;
  /** `<epoch>-<n>`: later events for a guild have a higher position. */
  position?: string;
  /** When dgw received the event, in Unix milliseconds. */
  receivedAt?: number;
  /** This event was delivered before (it may have been handled). */
  redelivered: boolean;
  queue: string;
}

export type Handler<D> = (data: D, meta: EventMeta) => unknown;

export interface Logger {
  info(msg: string, fields?: Record<string, unknown>): void;
  warn(msg: string, fields?: Record<string, unknown>): void;
}

export interface ConnectOptions {
  /**
   * dgw's own address, e.g. ws://dgw:8833, when it runs without RabbitMQ
   * (TRANSPORT=gateway). Set either this or amqpUrl.
   */
  url?: string;
  /**
   * With RabbitMQ, where to reach dgw: the bootstrap URL that `dgw join-info` prints
   * (with ISOLATION=prefix, the operator's AMQP URL). Control requests use
   * it; events are consumed with the bot's own login from the register
   * reply, on the same host.
   */
  amqpUrl?: string;
  /**
   * The bot key (from a register reply, or `dgw bot-key`). Instances that
   * have it need neither the Discord token nor the join key.
   */
  botKey?: string;
  /**
   * The Discord bot token, with joinKey: only for a bot's first instance
   * (or after the token was reset). dgw then runs the bot and replies with
   * the bot key, which the client uses from then on (see `bot.botKey`).
   * Never logged.
   */
  token?: string;
  /** The operator's join key (from `dgw keygen`): with token, and for rotateCredentials(). */
  joinKey?: string;
  service: string;
  /** Intent names, or a bitfield. */
  intents: readonly string[] | number;
  /** Narrows delivery to these events. Left out: everything the intents allow. */
  events?: readonly string[];
  /** shared (default): instances split the events. broadcast: each gets all. */
  mode?: Mode;
  /** guild (default): each guild's events in order. none: no ordering. */
  ordering?: Ordering;
  /** Event queues, 1 (default) to 64. */
  partitions?: number;
  queue?: QueueOptions;
  /** dgw's NAMESPACE. Default "dgw". */
  namespace?: string;
  /** Default: a random UUID per process. */
  instanceId?: string;
  /** Unacknowledged events per queue. Default 32. */
  prefetch?: number;
  /** Message IDs remembered to skip duplicates. Default 10000. */
  dedupeSize?: number;
  /** Timeout for each request to dgw. Default 10 s. */
  requestTimeoutMs?: number;
  /** How long connect() waits for dgw to come up. Default 60 s. */
  connectTimeoutMs?: number;
  /**
   * Keep the state of the guilds this instance gets events for (bot.guilds):
   * fetched from dgw when partitions are assigned, then updated by events.
   * Adds GUILDS to the intents and the guild events to `events`. Needs dgw's
   * cache (CACHE=on, the default).
   */
  cache?: boolean;
  logger?: Logger;
}

/** Options of {@link Bot.requestMembers}. */
export interface RequestMembersOptions {
  /** Members whose username starts with this; "" with limit 0 for all (needs GUILD_MEMBERS). */
  query?: string;
  /** Default 0: no limit (with query ""). */
  limit?: number;
  userIds?: string[];
  presences?: boolean;
  /** Default 60 s. */
  timeoutMs?: number;
}

/** The answer to {@link Bot.requestMembers}: every chunk put together. */
export interface MembersResult {
  members: APIGuildMember[];
  notFound: string[];
  presences: NonNullable<GatewayGuildMembersChunkDispatchData['presences']>;
}

/** Where to send Discord REST calls: dgw's proxy, which holds the real token and the rate limits. */
export interface RestTarget {
  /** Base URL, e.g. http://127.0.0.1:8833/api/v10. */
  url: string;
  /** Use as the bot token: send "Authorization: Bot <token>". dgw swaps in the real one. */
  token: string;
  /** Extra headers: X-Dgw-Service labels this service's requests in dgw. */
  headers: Record<string, string>;
}

/** dgw refused a request, or could not be reached. */
export class DgwError extends Error {
  readonly code: RejectCode | 'TIMEOUT' | 'NOT_REGISTERED';
  readonly reply?: Reply;

  constructor(code: DgwError['code'], message: string, reply?: Reply) {
    super(message);
    this.name = 'DgwError';
    this.code = code;
    if (reply) this.reply = reply;
  }

  /** Worth trying again: dgw is not running, did not answer, or asked to wait (retryAfterMs). */
  get retryable(): boolean {
    return this.code === 'UNAVAILABLE' || this.code === 'TIMEOUT' || this.code === 'JOIN_RATE_LIMITED';
  }
}

const noopLogger: Logger = { info() {}, warn() {} };

/**
 * Connects, registers and starts consuming. Add handlers right after it
 * returns, before awaiting anything else: events are held until then.
 */
export async function connect(options: ConnectOptions): Promise<Bot> {
  const bot = new Bot(options);
  await bot.start();
  return bot;
}

interface Pending {
  resolve(r: Reply): void;
  reject(e: Error): void;
  timer: NodeJS.Timeout;
}

interface ChunkCollector {
  result: MembersResult;
  seen: Set<number>;
  count: number;
  done(err?: Error): void;
}

/** One consumed queue. */
class Consumer {
  readonly queue: string;
  /** Set once consuming. */
  sub: Subscription | undefined;
  private readonly ordered: boolean;
  private readonly handle: (c: Consumer, d: Delivery) => Promise<void>;
  private buffer: Delivery[] = [];
  private running = 0;
  private stopping = false;
  private idle: (() => void) | undefined;

  constructor(queue: string, ordered: boolean, handle: (c: Consumer, d: Delivery) => Promise<void>) {
    this.queue = queue;
    this.ordered = ordered;
    this.handle = handle;
  }

  deliver(d: Delivery) {
    if (this.stopping) return; // returned to the queue when the subscription closes
    if (!this.ordered) {
      this.run(d);
      return;
    }
    this.buffer.push(d);
    if (this.running === 0) this.pump();
  }

  private pump() {
    const d = this.buffer.shift();
    if (d) this.run(d);
  }

  private run(d: Delivery) {
    this.running++;
    this.handle(this, d).finally(() => {
      this.running--;
      if (this.stopping) {
        if (this.running === 0) this.idle?.();
      } else if (this.ordered) {
        this.pump();
      }
    });
  }

  /**
   * Stops after the handlers running now. The unhandled events return to
   * the head of the queue, so the next consumer gets them first and in
   * order.
   */
  async stop() {
    this.stopping = true;
    this.buffer = [];
    if (this.running > 0) await new Promise<void>((r) => (this.idle = r));
    await this.sub?.close();
  }
}

export class Bot {
  readonly service: string;
  readonly instanceId: string;
  /** The last reply from dgw. */
  lastReply: Reply | undefined;

  /** active, or pending / approval_needed while dgw adds missing intents. */
  get status(): Reply['status'] | undefined {
    return this.lastReply?.status;
  }

  private readonly opts: ConnectOptions;
  private readonly log: Logger;
  private readonly handlers = new Map<string, Handler<any>[]>();
  private readonly errorHandlers: ((err: Error) => void)[] = [];
  private readonly recent: RecentIds;
  private readonly pending = new Map<string, Pending>();
  private readonly chunks = new Map<string, ChunkCollector>();
  private restClient: { rest: REST; url: string; token: string } | undefined;
  /** Partitions (of `synced.of`) whose guild state was fetched. */
  private synced = { of: 0, parts: new Set<number>() };
  private syncing: Promise<void> = Promise.resolve();
  /**
   * Queues whose partition is fetched again at their first delivery. With
   * one active consumer per partition, a new consumer waits until the
   * previous owner lets go, and the previous owner may consume events
   * after the first fetch: only a fetch once this consumer gets events is
   * certain to include them.
   */
  private readonly refetch = new Map<string, number>();
  /** The guilds' state, with the `cache` option. */
  readonly guilds = new GuildState();
  private consumers = new Map<string, Consumer>();
  /** The connection to dgw, for control requests. */
  private conn: Transport | undefined;
  /** Where events are consumed: the bot's own RabbitMQ login, or conn when it has none. */
  private data: EventSource | undefined;
  private dataLogin = '';
  private key: string | undefined;

  /** The bot key: given, or from dgw's reply to the first register. Store it to start further instances with it. */
  get botKey(): string | undefined {
    return this.key;
  }
  private heartbeat: NodeJS.Timeout | undefined;
  private closed = false;
  private reconnecting = false;
  // Deliveries wait until the code after `await connect()` has added its
  // handlers (it runs before the next macrotask).
  private readonly gate: Promise<void>;
  private openGate!: () => void;

  constructor(options: ConnectOptions) {
    if (!options.url === !options.amqpUrl) {
      throw new DgwError('BAD_REQUEST', 'pass url (dgw with TRANSPORT=gateway) or amqpUrl (RabbitMQ), and not both');
    }
    if (!options.botKey && !(options.token && options.joinKey)) {
      throw new DgwError('BAD_REQUEST', 'pass botKey, or token and joinKey (a bot\'s first instance)');
    }
    if (options.cache && (options.mode ?? 'shared') === 'shared' && options.ordering === 'none') {
      throw new DgwError('BAD_REQUEST', "cache needs ordering 'guild' or mode 'broadcast': with ordering 'none' instances split each guild's events");
    }
    this.opts = options;
    this.key = options.botKey;
    this.service = options.service;
    this.instanceId = options.instanceId ?? randomUUID();
    this.log = options.logger ?? noopLogger;
    this.recent = new RecentIds(options.dedupeSize ?? 10_000);
    this.gate = new Promise((r) => (this.openGate = r));
  }

  /** Handles one event. Handlers for an event run one after another; the event is acknowledged after the last. */
  on<K extends EventName>(event: K, handler: Handler<DispatchData[K]>): this;
  /** Handles events unknown to discord-api-types, or every event with "*". */
  on(event: string, handler: Handler<unknown>): this;
  on(event: string, handler: Handler<any>): this {
    const list = this.handlers.get(event) ?? [];
    list.push(handler);
    this.handlers.set(event, list);
    return this;
  }

  /** Errors thrown by handlers and connection problems. Without a listener they go to console.error. */
  onError(handler: (err: Error) => void): this {
    this.errorHandlers.push(handler);
    return this;
  }

  /**
   * Discord's REST API through dgw's proxy, which holds the real token and
   * keeps the rate limits: an `@discordjs/rest` client with a 60-second
   * timeout and no retries (the proxy retries 429s itself).
   */
  get rest(): REST {
    const t = this.restTarget;
    if (!t) {
      throw new DgwError('NOT_REGISTERED', 'no REST proxy yet: dgw sent no restUrl or restSecret');
    }
    const c = this.restClient;
    if (c && c.url === t.url && c.token === t.token) return c.rest;
    const rest = new REST({
      api: t.url.replace(/\/v\d+$/, ''),
      version: t.url.match(/\/v(\d+)$/)?.[1] ?? '10',
      timeout: 60_000,
      retries: 0,
      headers: t.headers,
    }).setToken(t.token);
    this.restClient = { rest, url: t.url, token: t.token };
    return rest;
  }

  /** Where the REST proxy is, for other HTTP clients. */
  get restTarget(): RestTarget | undefined {
    const url = this.lastReply?.restUrl;
    const token = this.lastReply?.restSecret;
    if (!url || !token) return undefined;
    return { url, token, headers: { 'X-Dgw-Service': this.service } };
  }

  /**
   * Fetches one guild's state from dgw and merges it into bot.guilds (also
   * without the cache option).
   */
  async fetchGuild(id: string): Promise<CachedGuild | undefined> {
    const res = await this.state(`/guilds/${encodeURIComponent(id)}`);
    if (res.status === 404) {
      const body = (await res.json().catch(() => ({}))) as { code?: string };
      if (body.code === 'UNKNOWN_GUILD') return undefined;
      throw new DgwError('BAD_REQUEST', `dgw: ${body.code ?? res.status}`);
    }
    if (!res.ok) throw new DgwError('UNAVAILABLE', `dgw answered ${res.status} for guild ${id}`);
    this.guilds.applySnapshot((await res.json()) as GuildSnapshot);
    return this.guilds.get(id);
  }

  /** The bot user and application, from dgw. */
  async self(): Promise<{ user: unknown; application: unknown }> {
    const res = await this.state('/self');
    if (!res.ok) throw new DgwError('UNAVAILABLE', `dgw answered ${res.status} for /self`);
    return (await res.json()) as { user: unknown; application: unknown };
  }

  /**
   * Waits until the state of the guilds in the partitions assigned so far
   * has been fetched (with the cache option).
   */
  async syncGuilds(): Promise<void> {
    await this.syncing;
  }

  /**
   * Sends a presence update to every shard. dgw keeps it for later logins.
   * dgw allows 60 commands a minute per shard; beyond, DgwError RATE_LIMITED.
   */
  async setPresence(presence: GatewayPresenceUpdateData): Promise<void> {
    await this.command(3, presence);
  }

  /**
   * Requests guild members (gateway opcode 8). dgw sends the chunks to this
   * instance only.
   */
  async requestMembers(guildId: string, options: RequestMembersOptions = {}): Promise<MembersResult> {
    const d: Record<string, unknown> = { guild_id: guildId };
    if (options.userIds) d['user_ids'] = options.userIds;
    else {
      d['query'] = options.query ?? '';
      d['limit'] = options.limit ?? 0;
    }
    if (options.presences) d['presences'] = true;
    const id = randomUUID();
    const result: MembersResult = { members: [], notFound: [], presences: [] };
    const done = new Promise<MembersResult>((resolve, reject) => {
      const timer = setTimeout(
        () => finish(new DgwError('TIMEOUT', `members of guild ${guildId}: not every chunk arrived`)),
        options.timeoutMs ?? 60_000,
      );
      const finish = (err?: Error) => {
        clearTimeout(timer);
        this.chunks.delete(id);
        if (err) reject(err);
        else resolve(result);
      };
      this.chunks.set(id, { result, seen: new Set(), count: 0, done: finish });
    });
    done.catch(() => {}); // rejected below if the command fails
    try {
      await this.command(8, d, id);
    } catch (err) {
      this.chunks.get(id)?.done(err as Error);
      throw err;
    }
    return done;
  }

  /**
   * Asks dgw to double the bot's shard count now, without a gap, whatever
   * its AUTO_RESHARD and RESHARD_AT settings say. dgw starts within a
   * minute; follow it with shards.changed on the status exchange. Throws
   * DgwError RESHARD_REFUSED when the count cannot double (SHARDS is set,
   * or Discord refused the doubled count), UNAVAILABLE right after dgw
   * starts.
   */
  async reshard(): Promise<ReshardResult> {
    const reply = await this.request(this.base('reshard'));
    if (reply.status === 'rejected' || !reply.reshard) {
      throw new DgwError(reply.code ?? 'BAD_REQUEST', `dgw rejected the reshard request: ${reply.code}: ${reply.message ?? ''}`, reply);
    }
    return reply.reshard;
  }

  private async command(op: 3 | 8, d: unknown, id?: string): Promise<Reply> {
    const reply = await this.request({ ...this.base('command'), op, d }, id);
    if (reply.status === 'rejected') {
      throw new DgwError(reply.code ?? 'BAD_REQUEST', `dgw rejected the command: ${reply.code}: ${reply.message ?? ''}`, reply);
    }
    return reply;
  }

  private state(path: string): Promise<Response> {
    const t = this.restTarget;
    if (!t) return Promise.reject(new DgwError('NOT_REGISTERED', 'no REST proxy URL or secret yet'));
    const base = t.url.replace(/\/api\/v\d+$/, '');
    return fetch(`${base}/dgw/v1${path}`, { headers: { Authorization: `Bot ${t.token}` } });
  }

  /** Fetches the state of newly assigned partitions and drops that of removed ones. */
  private sync(reply: Reply) {
    if (!this.opts.cache) return;
    const ordered = (this.opts.mode ?? 'shared') === 'shared';
    const of = ordered ? (this.opts.partitions ?? 1) : 1;
    const want = new Set(ordered ? reply.partitions : [0]);
    if (this.synced.of !== of) this.synced = { of, parts: new Set() };
    const added = [...want].filter((p) => !this.synced.parts.has(p));
    const removed = [...this.synced.parts].filter((p) => !want.has(p));
    if (added.length === 0 && removed.length === 0) return;
    this.synced.parts = want;
    if (removed.length > 0) this.guilds.drop((id) => want.has(guildPartition(id, of)));
    if (ordered) {
      for (const [q, p] of this.refetch) if (!want.has(p)) this.refetch.delete(q);
      reply.queues.forEach((q, i) => {
        const p = reply.partitions[i];
        if (p !== undefined && added.includes(p)) this.refetch.set(q, p);
      });
    }
    const prev = this.syncing;
    this.syncing = prev.then(async () => {
      for (const p of added) {
        try {
          await this.fetchPartition(p, of);
        } catch (err) {
          this.synced.parts.delete(p); // fetched again at the next heartbeat
          this.error(new Error(`fetching the guild state failed: ${String(err)}`));
        }
      }
    });
  }

  private async fetchPartition(p: number, of: number) {
    const res = await this.state(`/guilds?partition=${p}&partitions=${of}`);
    if (!res.ok || !res.body) throw new DgwError('UNAVAILABLE', `dgw answered ${res.status} for the guild state`);
    let buf = '';
    const dec = new TextDecoder();
    for await (const part of res.body) {
      buf += dec.decode(part as Uint8Array, { stream: true });
      let nl: number;
      while ((nl = buf.indexOf('\n')) >= 0) {
        const line = buf.slice(0, nl);
        buf = buf.slice(nl + 1);
        if (line.trim()) this.guilds.applySnapshot(JSON.parse(line) as GuildSnapshot);
      }
    }
    if (buf.trim()) this.guilds.applySnapshot(JSON.parse(buf) as GuildSnapshot);
  }

  /** The queues consumed now. */
  get queues(): string[] {
    return [...this.consumers.keys()];
  }

  /** Registers and starts consuming; retries while dgw is unreachable. */
  async start(): Promise<void> {
    const deadline = Date.now() + (this.opts.connectTimeoutMs ?? 60_000);
    for (let attempt = 0; ; attempt++) {
      try {
        await this.open();
        await this.syncing;
        setImmediate(this.openGate);
        return;
      } catch (err) {
        await this.teardown();
        const retry = !(err instanceof DgwError) || err.retryable;
        if (!retry || this.closed || Date.now() > deadline) throw err;
        this.log.warn('dgw not reachable yet; retrying', { err: String(err) });
        const after = err instanceof DgwError ? (err.reply?.retryAfterMs ?? 0) : 0;
        await sleep(Math.max(after, backoff(attempt)));
      }
    }
  }

  /**
   * Stops consuming after the running handlers, unregisters and disconnects.
   * removeService deletes the service's queues; removeBot also makes dgw
   * stop running the bot and delete its vhost and saved data.
   */
  async close(options: { removeService?: boolean; removeBot?: boolean } = {}): Promise<void> {
    if (this.closed) return;
    this.closed = true;
    clearTimeout(this.heartbeat);
    await Promise.all([...this.consumers.values()].map((c) => c.stop()));
    this.consumers.clear();
    try {
      await this.request({
        ...this.base('unregister'),
        ...(options.removeService ? { removeService: true } : {}),
        ...(options.removeBot ? { removeBot: true } : {}),
      });
    } catch (err) {
      this.log.warn('unregister failed; dgw removes the instance after missed heartbeats', { err: String(err) });
    }
    await this.teardown();
  }

  private async open() {
    const hooks: Hooks = {
      reply: (id, type, data) => this.onReply(id, type, data),
      undelivered: (id) => this.settle(id, new DgwError('UNAVAILABLE', 'dgw control is not consuming requests')),
      error: (err) => this.error(err),
      close: () => {
        if (this.conn === conn && !this.closed) void this.reconnect();
      },
    };
    let conn: Transport;
    try {
      conn = this.opts.url
        ? await connectGateway(this.opts.url, hooks)
        : await connectAmqp(
            {
              url: this.opts.amqpUrl!,
              namespace: this.opts.namespace ?? 'dgw',
              clientName: `dgw client ${this.service} ${this.instanceId}`,
            },
            hooks,
          );
    } catch (err) {
      if (err instanceof NotRunning) throw new DgwError('UNAVAILABLE', err.message);
      throw err;
    }
    this.conn = conn;

    const reply = await this.register();
    await this.useLogin(reply);
    await this.apply(reply);
    this.scheduleHeartbeat();
    this.log.info('registered', { service: this.service, instance: this.instanceId, queues: this.queues });
  }

  private async teardown() {
    clearTimeout(this.heartbeat);
    for (const [id] of this.pending) {
      this.settle(id, new DgwError('UNAVAILABLE', 'disconnected'));
    }
    this.consumers.clear();
    const conn = this.conn;
    const data = this.data;
    this.conn = undefined;
    this.data = undefined;
    this.dataLogin = '';
    if (data && data !== conn) await data.close();
    await conn?.close();
  }

  /**
   * Opens the connection events are consumed on, with the reply's broker
   * login (in the bot's vhost), or uses the control connection when there
   * is none (TRANSPORT=gateway, ISOLATION=prefix). A new login moves the consumers to it.
   */
  private async useLogin(reply: Reply) {
    const login = reply.broker;
    const key = login ? `${login.vhost}\n${login.username}\n${login.password}` : '';
    if (this.data && key === this.dataLogin) return;
    const conn = this.conn!;
    const next: EventSource = login
      ? await conn.login(login, () => {
          if (this.data === next && !this.closed) void this.reconnect();
        })
      : conn;
    const old = this.data;
    if (old) {
      // Unhandled events go back to their queues and come again on the new login.
      await Promise.all([...this.consumers.values()].map((c) => c.stop()));
      this.consumers.clear();
    }
    this.data = next;
    this.dataLogin = key;
    if (old && old !== this.conn) await old.close();
  }

  /**
   * Asks dgw for a new broker login for the bot (for example after a
   * password leaked) and moves this instance's consumers to it. Other
   * instances get it when they register again; the old login keeps
   * working for 10 minutes.
   */
  async rotateCredentials(): Promise<void> {
    if (!this.opts.joinKey) throw new DgwError('BAD_REQUEST', 'rotateCredentials needs the joinKey option');
    const reply = await this.request({ ...this.base('rotate_credentials'), joinKey: this.opts.joinKey });
    if (reply.status === 'rejected') {
      throw new DgwError(reply.code ?? 'BAD_REQUEST', `dgw rejected rotate_credentials: ${reply.code}: ${reply.message ?? ''}`, reply);
    }
    if (reply.botKey) this.key = reply.botKey;
    if (!reply.broker || !this.lastReply) return;
    await this.useLogin(reply);
    this.lastReply = { ...this.lastReply, broker: reply.broker };
    await this.apply(this.lastReply);
  }

  /** The fields every request has: the bot key once known, else the token. */
  private base<T extends Request['type']>(type: T) {
    const bot: BotAuth = this.key ? { key: this.key } : { token: this.opts.token ?? '' };
    return {
      type,
      v: PROTOCOL_VERSION,
      bot,
      service: this.service,
      instanceId: this.instanceId,
    };
  }

  private async reconnect() {
    if (this.reconnecting) return;
    this.reconnecting = true;
    this.error(new Error(`lost the connection to ${this.opts.url ? 'dgw' : 'RabbitMQ'}; reconnecting`));
    await this.teardown();
    for (let attempt = 0; !this.closed; attempt++) {
      await sleep(backoff(attempt));
      if (this.closed) break;
      try {
        await this.open();
        break;
      } catch (err) {
        await this.teardown();
        this.log.warn('reconnect failed', { err: String(err) });
      }
    }
    this.reconnecting = false;
  }

  private async register(): Promise<Reply> {
    const o = this.opts;
    const base = this.base('register');
    const reply = await this.request({
      ...base,
      ...(base.bot.token ? { joinKey: o.joinKey ?? '' } : {}),
      intents: !o.cache
        ? typeof o.intents === 'number' ? o.intents : [...o.intents]
        : typeof o.intents === 'number' ? o.intents | 1 : [...new Set([...o.intents, 'GUILDS'])],
      ...(o.events ? { events: o.cache ? [...new Set([...o.events, ...STATE_EVENTS])] : [...o.events] } : {}),
      ...(o.mode ? { mode: o.mode } : {}),
      ...(o.ordering ? { ordering: o.ordering } : {}),
      ...(o.partitions ? { partitions: o.partitions } : {}),
      ...(o.queue ? { queue: o.queue } : {}),
    });
    if (reply.status === 'rejected') {
      throw new DgwError(reply.code ?? 'BAD_REQUEST', `dgw rejected the registration: ${reply.code}: ${reply.message ?? ''}`, reply);
    }
    if (reply.botKey) this.key = reply.botKey;
    return reply;
  }

  private scheduleHeartbeat() {
    clearTimeout(this.heartbeat);
    const every = (this.lastReply?.heartbeatSeconds ?? 15) * 1000;
    this.heartbeat = setTimeout(() => void this.beat(), every);
    this.heartbeat.unref?.();
  }

  private async beat() {
    if (this.closed || !this.conn) return;
    try {
      let reply = await this.request(this.base('heartbeat'));
      if (reply.code === 'UNKNOWN_INSTANCE') {
        this.log.warn('dgw forgot this instance; registering again');
        reply = await this.register();
        await this.useLogin(reply);
      }
      if (reply.code === 'BOT_KEY_INVALID') {
        this.error(new DgwError('BOT_KEY_INVALID', 'dgw no longer accepts this bot key (replaced by rotate_credentials or a new token); restart the instance with the current one (dgw bot-key)', reply));
      }
      if (reply.code === 'BOT_TOKEN_INVALID') {
        this.error(new DgwError('BOT_TOKEN_INVALID', 'Discord rejected the bot token (was it reset?); register one instance with the new token and the join key', reply));
      }
      if (reply.status !== 'rejected') await this.apply({ ...reply, broker: reply.broker ?? this.lastReply?.broker });
    } catch (err) {
      if (!this.closed) this.error(err as Error);
    }
    if (!this.closed && this.conn) this.scheduleHeartbeat();
  }

  /** Starts and stops consumers to match the reply. */
  private async apply(reply: Reply) {
    const prev = this.lastReply;
    this.lastReply = reply;
    if (reply.blockedIntents?.length && reply.blockedIntents.join() !== prev?.blockedIntents?.join()) {
      this.error(new DgwError('INTENT_NOT_ALLOWED', `Discord refused intents ${reply.blockedIntents.join(', ')}; their events will not arrive`, reply));
    }
    if (reply.status !== prev?.status) {
      this.log.info('status', { status: reply.status, missingIntents: reply.missingIntents });
    }
    const conn = this.data;
    if (!conn || this.closed) return;
    const want = new Set(reply.queues);
    if (reply.interactionsQueue) want.add(reply.interactionsQueue);
    const stops: Promise<void>[] = [];
    for (const [q, c] of this.consumers) {
      if (!want.has(q)) {
        this.consumers.delete(q);
        stops.push(c.stop());
      }
    }
    await Promise.all(stops);
    const ordered = (this.opts.ordering ?? 'guild') === 'guild';
    for (const q of want) {
      if (this.consumers.has(q)) continue;
      const c = new Consumer(q, ordered && q !== reply.interactionsQueue, (c, d) => this.handle(c, d));
      this.consumers.set(q, c);
      c.sub = await conn.consume(q, this.opts.prefetch ?? 32, (d) => c.deliver(d), (err) => this.error(err));
    }
    // Consume first, fetch second: events since the fetch are not lost.
    this.sync(reply);
  }

  private async handle(c: Consumer, d: Delivery) {
    await this.gate;
    const part = this.refetch.get(c.queue);
    if (part !== undefined) {
      this.refetch.delete(c.queue);
      try {
        await this.syncing;
        await this.fetchPartition(part, this.synced.of);
      } catch (err) {
        this.error(new Error(`fetching the guild state failed: ${String(err)}`));
      }
    }
    const { messageId, name } = d;
    if (!messageId || !this.recent.has(messageId)) {
      const list = [...(this.handlers.get(name) ?? []), ...(this.handlers.get('*') ?? [])];
      if (this.opts.cache && d.position !== undefined && isStateEvent(name)) {
        try {
          // A copy: handlers may change the data they get.
          this.guilds.applyEvent(name, structuredClone(d.data()), d.position);
        } catch (err) {
          this.error(err as Error);
        }
      }
      if (list.length > 0) {
        const meta: EventMeta = { name, messageId, routingKey: d.routingKey, redelivered: d.redelivered, queue: c.queue };
        if (d.shard !== undefined) meta.shard = d.shard;
        if (d.position !== undefined) meta.position = d.position;
        if (d.receivedAt !== undefined) meta.receivedAt = d.receivedAt;
        try {
          const data = d.data();
          for (const handler of list) await handler(data, meta);
        } catch (err) {
          // Acknowledged anyway: retrying would block the guild's events
          // behind it. Handle errors inside the handler to retry.
          this.error(err as Error);
        }
      }
      if (messageId) this.recent.add(messageId);
    }
    d.ack();
  }

  private request(req: Request, id: string = randomUUID()): Promise<Reply> {
    const conn = this.conn;
    if (!conn) return Promise.reject(new DgwError('UNAVAILABLE', 'not connected'));
    const timeout = this.opts.requestTimeoutMs ?? 10_000;
    return new Promise<Reply>((resolve, reject) => {
      const timer = setTimeout(() => {
        this.settle(id, new DgwError('TIMEOUT', `dgw did not answer the ${req.type} request`));
      }, timeout);
      this.pending.set(id, { resolve, reject, timer });
      try {
        conn.request(id, req, timeout);
      } catch (err) {
        this.settle(id, new DgwError('UNAVAILABLE', String(err)));
      }
    });
  }

  private onReply(id: string, type: string | undefined, data: () => unknown) {
    if (type === 'GUILD_MEMBERS_CHUNK') {
      const c = this.chunks.get(id);
      if (!c) return; // timed out
      try {
        const chunk = data() as GatewayGuildMembersChunkDispatchData;
        if (c.seen.has(chunk.chunk_index)) return;
        c.seen.add(chunk.chunk_index);
        c.count = chunk.chunk_count;
        c.result.members.push(...chunk.members);
        c.result.notFound.push(...((chunk.not_found ?? []) as string[]));
        c.result.presences.push(...(chunk.presences ?? []));
        if (c.seen.size >= c.count) c.done();
      } catch (err) {
        c.done(err as Error);
      }
      return;
    }
    try {
      this.settle(id, data() as Reply);
    } catch (err) {
      this.settle(id, err as Error);
    }
  }

  private settle(id: string | undefined, result: Reply | Error) {
    const p = id ? this.pending.get(id) : undefined;
    if (!p || !id) return;
    this.pending.delete(id);
    clearTimeout(p.timer);
    if (result instanceof Error) p.reject(result);
    else p.resolve(result);
  }

  private error(err: Error) {
    if (this.errorHandlers.length === 0) {
      console.error('[dgw]', err);
      return;
    }
    for (const h of this.errorHandlers) h(err);
  }
}

function backoff(attempt: number): number {
  const base = Math.min(15_000, 200 * 2 ** Math.min(attempt, 10));
  return base / 2 + Math.random() * (base / 2);
}

const stateEvents = new Set<string>([...STATE_EVENTS, ...EXTRA_STATE_EVENTS]);
const isStateEvent = (name: string) => stateEvents.has(name);
