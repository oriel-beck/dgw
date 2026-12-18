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

export interface RegisterRequest {
  type: 'register';
  v: number;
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
  service: string;
  instanceId: string;
}

export interface UnregisterRequest {
  type: 'unregister';
  v: number;
  service: string;
  instanceId: string;
  removeService?: boolean;
}

export interface CommandRequest {
  type: 'command';
  v: number;
  service: string;
  instanceId: string;
  /** 3 (presence update) or 8 (request guild members). */
  op: 3 | 8;
  d: unknown;
}

export type Request = RegisterRequest | HeartbeatRequest | UnregisterRequest | CommandRequest;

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
  | 'INSECURE_TRANSPORT'
  | 'UNAVAILABLE'
  | 'SHARD_NOT_CONNECTED'
  | 'UNSUPPORTED_VERSION';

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
  /** The REST proxy's base URL (Discord's paths below it). */
  restUrl?: string;
  /** The proxy's secret, only when dgw generated it (REST_PROXY_SECRET unset). */
  restSecret?: string;
  /** The nonce dgw gave a request guild members command. */
  nonce?: string;
  /** With RATE_LIMITED: when to retry. */
  retryAfterMs?: number;
  /** With UNSUPPORTED_VERSION: the protocol versions dgw accepts. */
  supportedVersions?: number[];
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
