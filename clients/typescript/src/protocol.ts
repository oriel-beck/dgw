// The control protocol, version 1. Mirrors internal/control/protocol.go.

export const PROTOCOL_VERSION = 1;

export type Mode = 'shared' | 'broadcast';
export type Ordering = 'guild' | 'none';

export interface QueueOptions {
  /** How long an event may wait in the queue. Default 600 (10 minutes). */
  messageTtlSeconds?: number;
  /** Queue size limit; the oldest events are dropped beyond it. Default 1 GiB. */
  maxBytes?: number;
}

/**
 * Which bot a request is for: its token (only to join: register and
 * rotate_credentials, with the join key) or the bot key dgw gave it.
 */
export type BotAuth = { token: string; key?: never } | { key: string; token?: never };

export interface RegisterRequest {
  type: 'register';
  v: number;
  bot: BotAuth;
  /** The operator's join key (dgw keygen); required with bot.token. */
  joinKey?: string;
  service: string;
  instanceId: string;
  intents: string[] | number;
  events?: string[];
  mode?: Mode;
  ordering?: Ordering;
  partitions?: number;
  queue?: QueueOptions;
}

export interface HeartbeatRequest {
  type: 'heartbeat';
  v: number;
  bot: BotAuth;
  service: string;
  instanceId: string;
}

export interface UnregisterRequest {
  type: 'unregister';
  v: number;
  bot: BotAuth;
  service: string;
  instanceId: string;
  removeService?: boolean;
  /** Also make dgw stop running the bot and delete its vhost and data. */
  removeBot?: boolean;
}

/** A new broker login for the bot; the old one keeps working for 10 minutes. */
export interface RotateCredentialsRequest {
  type: 'rotate_credentials';
  v: number;
  bot: BotAuth;
  joinKey: string;
  service: string;
  instanceId: string;
}

export interface CommandRequest {
  type: 'command';
  v: number;
  bot: BotAuth;
  service: string;
  instanceId: string;
  /** 3 (presence update) or 8 (request guild members). */
  op: 3 | 8;
  d: unknown;
}

/** Asks dgw to double the bot's shard count now, without a gap. */
export interface ReshardRequest {
  type: 'reshard';
  v: number;
  bot: BotAuth;
  service: string;
  instanceId: string;
}

export type Request =
  | RegisterRequest
  | HeartbeatRequest
  | UnregisterRequest
  | CommandRequest
  | RotateCredentialsRequest
  | ReshardRequest;

export type Status = 'active' | 'pending' | 'approval_needed' | 'rejected' | 'removed' | 'ok';

export type RejectCode =
  | 'INTENT_NOT_ALLOWED'
  | 'EVENT_NOT_COVERED'
  | 'QUEUE_CONFIG_CONFLICT'
  | 'BAD_REQUEST'
  | 'UNKNOWN_INSTANCE'
  | 'RATE_LIMITED'
  | 'JOIN_KEY_INVALID'
  | 'JOIN_RATE_LIMITED'
  | 'BOT_TOKEN_INVALID'
  | 'BOT_KEY_INVALID'
  | 'INSECURE_TRANSPORT'
  | 'UNAVAILABLE'
  | 'SHARD_NOT_CONNECTED'
  | 'UNSUPPORTED_VERSION'
  | 'RESHARD_REFUSED';

/** A reshard reply: the shard count doubles from `from` to `to`. */
export interface ReshardResult {
  from: number;
  to: number;
  /** It was doubling already; nothing new was asked. */
  doubling: boolean;
}

/** The bot's own RabbitMQ login: consume the queues with it, in its vhost. */
export interface BrokerLogin {
  vhost: string;
  username: string;
  password: string;
}

export interface Reply {
  status: Status;
  code?: RejectCode;
  message?: string;
  /** Event queues this instance consumes now. */
  queues: string[];
  partitions: number[];
  /** Interactions queue, consumed by every instance. */
  interactionsQueue?: string;
  /** Intents not active on every shard yet (status pending or approval_needed). */
  missingIntents: string[];
  /** Intents Discord refused; their events will not arrive. */
  blockedIntents: string[];
  shardsReady?: string;
  heartbeatSeconds?: number;
  /** How long Discord took to acknowledge each shard's last heartbeat, by shard ID. null: not known yet. */
  gatewayLatencyMs?: (number | null)[];
  /** The REST proxy's base URL (Discord's paths below it). */
  restUrl?: string;
  /** The bot's REST proxy secret: send "Authorization: Bot <restSecret>". */
  restSecret?: string;
  /** The nonce dgw gave a request guild members command. */
  nonce?: string;
  /** With RATE_LIMITED, JOIN_RATE_LIMITED and UNAVAILABLE: when to retry. */
  retryAfterMs?: number;
  /** With UNSUPPORTED_VERSION: the protocol versions dgw accepts. */
  supportedVersions?: number[];
  /** register and rotate_credentials: the bot's application ID. */
  applicationId?: string;
  /** register and rotate_credentials: the bot's login (absent with ISOLATION=prefix). */
  broker?: BrokerLogin;
  /** register and rotate_credentials: the bot key, for every later request instead of the token. */
  botKey?: string;
  /** reshard: what doubles. */
  reshard?: ReshardResult;
}

/** Names under a namespace; mirrors broker.Names. */
export function names(namespace: string) {
  return {
    events: `${namespace}.events`,
    control: `${namespace}.control`,
    status: `${namespace}.status`,
    controlKey: 'request',
  };
}
