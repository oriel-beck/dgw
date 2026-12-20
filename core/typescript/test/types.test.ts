// Compile-time checks of the handler types (npm run typecheck); the test
// itself only checks the runtime error type.
import assert from 'node:assert/strict';
import { test } from 'node:test';
import { Bot, DgwError } from '../src/index.ts';

test('handler payloads are typed by event name', () => {
  const bot = new Bot({ amqpUrl: 'amqp://unused', token: 't', joinKey: 'k', service: 'svc', intents: ['GUILD_MESSAGES'] });
  bot.on('MESSAGE_CREATE', (m) => {
    const content: string = m.content;
    const guild: string | undefined = m.guild_id;
    return [content, guild];
  });
  bot.on('SOME_FUTURE_EVENT', (d: unknown) => d);
  // @ts-expect-error: GUILD_CREATE has no content field
  bot.on('GUILD_CREATE', (g) => g.content);
  assert.equal(bot.queues.length, 0);
});

test('DgwError says whether to retry', () => {
  assert.equal(new DgwError('UNAVAILABLE', 'x').retryable, true);
  assert.equal(new DgwError('JOIN_RATE_LIMITED', 'x').retryable, true);
  assert.equal(new DgwError('INTENT_NOT_ALLOWED', 'x').retryable, false);
  assert.equal(new DgwError('JOIN_KEY_INVALID', 'x').retryable, false);
  assert.equal(new DgwError('BOT_TOKEN_INVALID', 'x').retryable, false);
});

test('rest and ready need the proxy from the reply', async () => {
  const bot = new Bot({ amqpUrl: 'amqp://unused', token: 't', joinKey: 'k', service: 'svc', intents: [] });
  assert.equal(bot.restUrl, undefined);
  await assert.rejects(bot.rest('GET', '/users/@me'), /no REST proxy/);
  await assert.rejects(bot.ready(), /no REST proxy/);
  bot.lastReply = {
    status: 'active', queues: [], partitions: [], missingIntents: [], blockedIntents: [],
    restUrl: 'http://127.0.0.1:8833/api/v10', restSecret: 'generated',
  };
  assert.equal(bot.restUrl, 'http://127.0.0.1:8833/api/v10');
  assert.equal(bot.restSecret, 'generated');
});

test('rest sends the secret, the service label and JSON', async (t) => {
  const calls: { url: string; init: RequestInit }[] = [];
  t.mock.method(globalThis, 'fetch', async (url: string, init: RequestInit) => {
    calls.push({ url, init });
    return new Response('{}');
  });
  const bot = new Bot({ amqpUrl: 'amqp://unused', botKey: 'dgwk_x', service: 'svc', intents: [] });
  bot.lastReply = {
    status: 'active', queues: [], partitions: [], missingIntents: [], blockedIntents: [],
    restUrl: 'http://127.0.0.1:8833/api/v10', restSecret: 'generated',
  };
  await bot.rest('POST', '/channels/1/messages', { content: 'hi' });
  const [call] = calls;
  assert.equal(call?.url, 'http://127.0.0.1:8833/api/v10/channels/1/messages');
  assert.equal(call?.init.method, 'POST');
  assert.equal(call?.init.body, '{"content":"hi"}');
  const h = new Headers(call?.init.headers);
  assert.equal(h.get('authorization'), 'Bot generated');
  assert.equal(h.get('x-dgw-service'), 'svc');
  assert.equal(h.get('content-type'), 'application/json');
});

test('needs a bot key, or a token with the join key', () => {
  assert.throws(() => new Bot({ amqpUrl: 'amqp://unused', service: 'svc', intents: [] }), /botKey, or token and joinKey/);
  assert.throws(() => new Bot({ amqpUrl: 'amqp://unused', token: 't', service: 'svc', intents: [] }), /botKey, or token and joinKey/);
  const k = new Bot({ amqpUrl: 'amqp://unused', botKey: 'dgwk_x', service: 'svc', intents: [] });
  assert.equal(k.botKey, 'dgwk_x');
  assert.equal(new Bot({ amqpUrl: 'amqp://unused', token: 't', joinKey: 'k', service: 'svc', intents: [] }).botKey, undefined);
});
