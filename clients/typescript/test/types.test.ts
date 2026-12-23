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

test('rest uses the secret from the reply', () => {
  const bot = new Bot({ amqpUrl: 'amqp://unused', token: 't', joinKey: 'k', service: 'svc', intents: [] });
  assert.equal(bot.restTarget, undefined);
  assert.throws(() => bot.rest, /no REST proxy/);
  const reply = {
    status: 'active' as const, queues: [], partitions: [], missingIntents: [], blockedIntents: [],
    restUrl: 'http://127.0.0.1:8833/api/v10', restSecret: 'generated',
  };
  bot.lastReply = reply;
  assert.deepEqual(bot.restTarget, { url: 'http://127.0.0.1:8833/api/v10', token: 'generated', headers: { 'X-Dgw-Service': 'svc' } });
  const rest = bot.rest;
  assert.equal(rest.options.api, 'http://127.0.0.1:8833/api');
  assert.equal(rest.options.version, '10');
  assert.equal(rest.options.timeout, 60_000);
  assert.equal(rest.options.retries, 0);
  assert.deepEqual(rest.options.headers, { 'X-Dgw-Service': 'svc' });
  assert.equal(bot.rest, rest, 'one client while the target stays the same');
});

test('needs a bot key, or a token with the join key', () => {
  assert.throws(() => new Bot({ amqpUrl: 'amqp://unused', service: 'svc', intents: [] }), /botKey, or token and joinKey/);
  assert.throws(() => new Bot({ amqpUrl: 'amqp://unused', token: 't', service: 'svc', intents: [] }), /botKey, or token and joinKey/);
  const k = new Bot({ amqpUrl: 'amqp://unused', botKey: 'dgwk_x', service: 'svc', intents: [] });
  assert.equal(k.botKey, 'dgwk_x');
  assert.equal(new Bot({ amqpUrl: 'amqp://unused', token: 't', joinKey: 'k', service: 'svc', intents: [] }).botKey, undefined);
});

test('cache refuses shared delivery without guild ordering', () => {
  assert.throws(
    () => new Bot({ amqpUrl: 'amqp://unused', token: 't', joinKey: 'k', service: 'svc', intents: [], cache: true, ordering: 'none' }),
    /cache needs ordering 'guild'/,
  );
  new Bot({ amqpUrl: 'amqp://unused', token: 't', joinKey: 'k', service: 'svc', intents: [], cache: true, mode: 'broadcast', ordering: 'none' });
});

test('one of url and amqpUrl', () => {
  const rest = { botKey: 'dgwk_x', service: 'svc', intents: [] };
  new Bot({ url: 'ws://unused', ...rest });
  assert.throws(() => new Bot(rest), /url .* or amqpUrl/);
  assert.throws(() => new Bot({ url: 'ws://unused', amqpUrl: 'amqp://unused', ...rest }), /not both/);
});
