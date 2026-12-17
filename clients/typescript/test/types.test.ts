// Compile-time checks of the handler types (npm run typecheck); the test
// itself only checks the runtime error type.
import assert from 'node:assert/strict';
import { test } from 'node:test';
import { Bot, DgwError } from '../src/index.ts';

test('handler payloads are typed by event name', () => {
  const bot = new Bot({ amqpUrl: 'amqp://unused', service: 'svc', intents: ['GUILD_MESSAGES'] });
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
  assert.equal(new DgwError('INTENT_NOT_ALLOWED', 'x').retryable, false);
});

test('rest uses the generated secret unless one is configured', () => {
  const bot = new Bot({ amqpUrl: 'amqp://unused', service: 'svc', intents: [] });
  assert.equal(bot.rest, undefined);
  const reply = {
    status: 'active' as const, queues: [], partitions: [], missingIntents: [], blockedIntents: [],
    restUrl: 'http://127.0.0.1:8833/api/v10', restSecret: 'generated',
  };
  bot.lastReply = reply;
  assert.deepEqual(bot.rest, { url: 'http://127.0.0.1:8833/api/v10', token: 'generated', headers: { 'X-Dgw-Service': 'svc' } });
  const own = new Bot({ amqpUrl: 'amqp://unused', service: 'svc', intents: [], restSecret: 'mine' });
  own.lastReply = { ...reply, restSecret: undefined };
  assert.equal(own.rest?.token, 'mine');
});
