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

export type Request = RegisterRequest | HeartbeatRequest | UnregisterRequest;

export type Status = 'active' | 'pending' | 'approval_needed' | 'rejected' | 'removed';

export type RejectCode =
  | 'INTENT_NOT_ALLOWED'
  | 'EVENT_NOT_COVERED'
  | 'QUEUE_CONFIG_CONFLICT'
  | 'BAD_REQUEST'
  | 'UNKNOWN_INSTANCE';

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
