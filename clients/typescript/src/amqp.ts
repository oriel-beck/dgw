import type { ChannelModel, ConsumeMessage } from 'amqplib';
import type { BrokerLogin } from './protocol.ts';
import { names } from './protocol.ts';
import type { Delivery, EventSource, Hooks, Subscription, Transport } from './transport.ts';

/** The control exchange does not exist: dgw has not started yet. */
export class NotRunning extends Error {}

interface AmqpOptions {
  url: string;
  namespace: string;
  /** Shown in RabbitMQ's management UI. */
  clientName: string;
}

// Loaded only when used: with a gateway `url` nothing needs amqplib.
async function open(url: string, name: string): Promise<ChannelModel> {
  const { default: amqp } = await import('amqplib');
  const conn = await amqp.connect(url, { clientProperties: { connection_name: name } });
  conn.on('error', () => {}); // 'close' follows
  return conn;
}

/** TRANSPORT=rabbitmq: control requests over dgw's control exchange. */
export async function connectAmqp(o: AmqpOptions, hooks: Hooks): Promise<Transport> {
  const n = names(o.namespace);
  const conn = await open(o.url, o.clientName);
  let closed = false;
  try {
    // Instances never declare dgw's exchanges; until dgw has, it is not running.
    const probe = await conn.createChannel();
    probe.on('error', () => {});
    try {
      await probe.checkExchange(n.control);
    } catch {
      throw new NotRunning(`exchange ${n.control} not found: is dgw running with NAMESPACE=${o.namespace}?`);
    }
    await probe.close().catch(() => {});
    const rpc = await conn.createChannel();
    rpc.on('error', () => {});
    rpc.on('return', (msg) => hooks.undelivered(msg.properties.correlationId));
    await rpc.consume(
      'amq.rabbitmq.reply-to',
      (msg) => {
        if (!msg) return;
        const { correlationId, type } = msg.properties;
        hooks.reply(correlationId, type, () => JSON.parse(msg.content.toString('utf8')));
      },
      { noAck: true },
    );
    conn.on('close', () => {
      if (!closed) hooks.close();
    });
    const events = source(conn);
    return {
      ...events,
      request(id, body, timeoutMs) {
        rpc.publish(n.control, n.controlKey, Buffer.from(JSON.stringify(body)), {
          replyTo: 'amq.rabbitmq.reply-to',
          correlationId: id,
          contentType: 'application/json',
          expiration: String(timeoutMs),
          mandatory: true,
        });
      },
      async login(login: BrokerLogin, onClose) {
        const u = new URL(o.url);
        u.username = encodeURIComponent(login.username);
        u.password = encodeURIComponent(login.password);
        u.pathname = '/' + encodeURIComponent(login.vhost);
        const own = await open(u.toString(), `${o.clientName} events`);
        own.on('close', onClose);
        return source(own);
      },
      close() {
        closed = true;
        return events.close();
      },
    };
  } catch (err) {
    await conn.close().catch(() => {});
    throw err;
  }
}

function source(conn: ChannelModel): EventSource {
  return {
    async consume(queue, prefetch, deliver, onError): Promise<Subscription> {
      const ch = await conn.createChannel();
      ch.on('error', onError);
      await ch.prefetch(prefetch);
      await ch.consume(queue, (msg) => {
        if (!msg) return;
        deliver(delivery(msg, () => {
          try {
            ch.ack(msg);
          } catch {
            // The channel is gone; RabbitMQ delivers the event again.
          }
        }));
      });
      // Closing the channel (not just cancelling) returns the unhandled
      // events, so the next consumer gets them first and in order.
      return { close: () => ch.close().catch(() => {}) };
    },
    close: () => conn.close().catch(() => {}),
  };
}

function delivery(msg: ConsumeMessage, ack: () => void): Delivery {
  const p = msg.properties;
  const h = p.headers ?? {};
  const d: Delivery = {
    name: typeof p.type === 'string' ? p.type : '',
    messageId: typeof p.messageId === 'string' ? p.messageId : '',
    routingKey: msg.fields.routingKey,
    redelivered: msg.fields.redelivered,
    data: () => JSON.parse(msg.content.toString('utf8')),
    ack,
  };
  if (typeof h['x-dgw-shard'] === 'string') d.shard = h['x-dgw-shard'];
  if (typeof h['x-dgw-pos'] === 'string') d.position = h['x-dgw-pos'];
  if (h['x-dgw-received-ms'] !== undefined) d.receivedAt = Number(h['x-dgw-received-ms']);
  return d;
}
