import type { Delivery, Hooks, Transport } from './transport.ts';

/** Frames from dgw; see spec/gateway.schema.json. */
type Frame =
  | { op: 'hello'; v: number; pingSeconds: number }
  | { op: 'ping' }
  | { op: 'reply'; id: string; t?: string; d: unknown }
  | { op: 'event'; q: string; tag: number; id: string; t: string; key: string; shard: string; pos: string; at: number; redelivered?: boolean; d: unknown }
  | { op: 'status'; app: string; t: string; d: unknown }
  | { op: 'error'; code: string; q?: string; message: string };

const CONNECT_TIMEOUT_MS = 10_000;

/** TRANSPORT=gateway: one WebSocket to dgw for requests and events. */
export async function connectGateway(url: string, hooks: Hooks): Promise<Transport> {
  const u = new URL(url);
  u.protocol = u.protocol.replace('http', 'ws');
  if (u.pathname === '/' || u.pathname === '') u.pathname = '/dgw/v1/gateway';
  const ws = new WebSocket(u);
  const consumers = new Map<string, (d: Delivery) => void>();
  let silent: NodeJS.Timeout | undefined;
  let silence = CONNECT_TIMEOUT_MS;
  let ended = false; // no more hooks

  const send = (frame: object) => {
    if (ws.readyState !== WebSocket.OPEN) throw new Error('not connected to dgw');
    ws.send(JSON.stringify(frame));
  };
  const alive = () => {
    clearTimeout(silent);
    silent = setTimeout(() => end(new Error('dgw stopped answering')), silence);
    silent.unref?.();
  };
  let ready: (() => void) | undefined;
  let failed: ((err: Error) => void) | undefined;
  const end = (err: Error) => {
    clearTimeout(silent);
    if (ended) return;
    ended = true;
    consumers.clear();
    ws.close();
    if (failed) failed(err);
    else hooks.close();
  };

  ws.addEventListener('close', (e) => end(new Error(`dgw closed the connection (${e.code}${e.reason ? ` ${e.reason}` : ''})`)));
  ws.addEventListener('error', () => end(new Error(`cannot connect to ${u.host}`)));
  ws.addEventListener('message', (e) => {
    if (ended) return;
    alive();
    let f: Frame;
    try {
      f = JSON.parse(e.data as string) as Frame;
    } catch (err) {
      hooks.error(err as Error);
      return;
    }
    switch (f.op) {
      case 'hello':
        silence = f.pingSeconds * 3000;
        alive();
        ready?.();
        break;
      case 'ping':
        send({ op: 'pong' });
        break;
      case 'reply': {
        const { d } = f;
        hooks.reply(f.id, f.t, () => d);
        break;
      }
      case 'event': {
        const { q, tag, d } = f;
        consumers.get(q)?.({
          name: f.t,
          messageId: f.id,
          routingKey: f.key,
          redelivered: f.redelivered ?? false,
          shard: f.shard,
          position: f.pos,
          receivedAt: f.at,
          data: () => d,
          ack: () => {
            if (!ended && ws.readyState === WebSocket.OPEN) send({ op: 'ack', q, tags: [tag] });
          },
        });
        break;
      }
      case 'error':
        hooks.error(new Error(`dgw: ${f.code}: ${f.message}${f.q ? ` (${f.q})` : ''}`));
        break;
    }
  });

  alive();
  await new Promise<void>((resolve, reject) => {
    ready = resolve;
    failed = reject;
  });
  failed = undefined;

  return {
    request: (id, body) => send({ op: 'request', id, d: body }),
    login: () => Promise.reject(new Error('dgw sent a RabbitMQ login over its gateway')),
    async consume(queue, prefetch, deliver) {
      consumers.set(queue, deliver);
      send({ op: 'consume', q: queue, prefetch });
      return {
        async close() {
          if (consumers.get(queue) !== deliver) return;
          consumers.delete(queue);
          if (!ended) send({ op: 'cancel', q: queue });
        },
      };
    },
    async close() {
      if (ended) return;
      ended = true;
      clearTimeout(silent);
      await new Promise<void>((resolve) => {
        const t = setTimeout(resolve, 2000);
        ws.addEventListener('close', () => {
          clearTimeout(t);
          resolve();
        });
        ws.close(1000);
      });
    },
  };
}
