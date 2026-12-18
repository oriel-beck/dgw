import assert from 'node:assert/strict';
import { test } from 'node:test';
import { GuildState, comparePositions, guildPartition, type GuildSnapshot } from '../src/state.ts';

const G = '4194304';

function snapshot(asOf: string, channels: [string, string, string][], extra: Partial<GuildSnapshot> = {}): GuildSnapshot {
  return {
    id: G,
    asOf,
    guild: { pos: '1-1', data: { id: G, name: 'g' } as any },
    channels: channels.map(([id, name, pos]) => ({ pos, data: { id, name } as any })),
    roles: [],
    threads: [],
    ...extra,
  };
}

const names = (s: GuildState) =>
  [...(s.get(G)?.channels.values() ?? [])].map((c: any) => `${c.id}:${c.name}`).sort();

test('positions compare by epoch, then sequence', () => {
  assert.ok(comparePositions('9-100', '10-1') < 0);
  assert.ok(comparePositions('10-2', '10-10') < 0);
  assert.equal(comparePositions('10-2', '10-2'), 0);
  assert.equal(guildPartition('4194304', 1), 0);
  assert.equal(guildPartition(String(5n << 22n), 3), 2);
  assert.equal(guildPartition(String(65n << 22n), 64), 1);
});

test('an event newer than the snapshot wins', () => {
  const s = new GuildState();
  s.applyEvent('CHANNEL_UPDATE', { id: '10', guild_id: G, name: 'new' }, '5-20');
  s.applySnapshot(snapshot('5-15', [['10', 'old', '5-10'], ['11', 'b', '5-11']]));
  assert.deepEqual(names(s), ['10:new', '11:b']);
});

test('a snapshot newer than the events wins', () => {
  const s = new GuildState();
  s.applyEvent('CHANNEL_UPDATE', { id: '10', guild_id: G, name: 'event' }, '5-20');
  s.applySnapshot(snapshot('5-30', [['10', 'snap', '5-25']]));
  assert.deepEqual(names(s), ['10:snap']);
});

test('a deletion consumed first keeps an older snapshot from bringing the object back', () => {
  const s = new GuildState();
  s.applyEvent('CHANNEL_DELETE', { id: '10', guild_id: G }, '5-20');
  s.applySnapshot(snapshot('5-15', [['10', 'stale', '5-10']]));
  assert.deepEqual(names(s), []);
  // A later create wins over the deletion.
  s.applyEvent('CHANNEL_CREATE', { id: '10', guild_id: G, name: 'again' }, '5-21');
  assert.deepEqual(names(s), ['10:again']);
});

test('deletions are forgotten after the tombstone time', () => {
  let now = 0;
  const s = new GuildState({ tombstoneMs: 1000, now: () => now });
  s.applyEvent('CHANNEL_DELETE', { id: '10', guild_id: G }, '5-20');
  now = 2000;
  s.applySnapshot(snapshot('5-15', [['10', 'stale', '5-10']]));
  assert.deepEqual(names(s), ['10:stale']);
});

test('objects missing from a snapshot are dropped unless newer', () => {
  const s = new GuildState();
  s.applySnapshot(snapshot('5-10', [['10', 'a', '5-1'], ['11', 'b', '5-2']]));
  s.applyEvent('CHANNEL_CREATE', { id: '12', guild_id: G, name: 'fresh' }, '5-40');
  // Channel 11 was deleted by 5-30; 12 is newer than the snapshot.
  s.applySnapshot(snapshot('5-30', [['10', 'a', '5-1']]));
  assert.deepEqual(names(s), ['10:a', '12:fresh']);
});

test('GUILD_CREATE, roles, threads and leaving', () => {
  const s = new GuildState();
  s.applyEvent(
    'GUILD_CREATE',
    {
      id: G, name: 'joined', members: [{}], channels: [{ id: '10', name: 'general' }],
      roles: [{ id: G, name: '@everyone' }], threads: [{ id: '20', parent_id: '10', name: 't' }],
    },
    '7-1',
  );
  const g = s.get(G);
  assert.equal((g?.data as any).name, 'joined');
  assert.equal((g?.data as any).members, undefined);
  assert.equal(g?.threads.size, 1);
  s.applyEvent('GUILD_ROLE_CREATE', { guild_id: G, role: { id: '30', name: 'mod' } }, '7-2');
  s.applyEvent('GUILD_ROLE_DELETE', { guild_id: G, role_id: G }, '7-3');
  assert.deepEqual([...(s.get(G)?.roles.keys() ?? [])], ['30']);
  s.applyEvent('THREAD_UPDATE', { id: '20', guild_id: G, parent_id: '10', thread_metadata: { archived: true } }, '7-4');
  assert.equal(s.get(G)?.threads.size, 0);
  s.applyEvent('THREAD_CREATE', { id: '21', guild_id: G, parent_id: '10' }, '7-5');
  s.applyEvent('CHANNEL_DELETE', { id: '10', guild_id: G }, '7-6');
  assert.equal(s.get(G)?.threads.size, 0);
  s.applyEvent('GUILD_DELETE', { id: G, unavailable: true }, '7-7');
  assert.equal(s.get(G)?.unavailable, true);
  s.applyEvent('GUILD_DELETE', { id: G }, '7-8');
  assert.equal(s.get(G), undefined);
  // An older snapshot does not bring the guild back.
  s.applySnapshot(snapshot('7-5', []));
  assert.equal(s.get(G), undefined);
});

// The guild-state conformance fixture, shared with dgw's cache tests.
test('guild-state fixture: GUILD_CREATE and every update rebuild to the current guild', async () => {
  const { readFile } = await import('node:fs/promises');
  const fx = JSON.parse(await readFile(new URL('../../../spec/testdata/guild-state.json', import.meta.url), 'utf8'));
  const s = new GuildState();
  s.applyEvent('GUILD_CREATE', fx.create, '1-1');
  fx.events.forEach((e: { name: string; data: unknown }, i: number) => s.applyEvent(e.name, e.data, `1-${i + 2}`));
  const g = s.get(fx.create.id)!;
  const rebuilt = { ...g.data, channels: [...g.channels.values()], roles: [...g.roles.values()], threads: [...g.threads.values()] };
  assert.deepEqual(normalize(rebuilt), normalize(fx.want));
});

/** Sorts lists of objects by id (sound_id), and object keys, for comparison. */
function normalize(v: any): any {
  if (Array.isArray(v)) {
    const idOf = (o: any) => String(o?.id ?? o?.sound_id ?? '');
    return v.map(normalize).sort((a, b) => (idOf(a) < idOf(b) ? -1 : idOf(a) > idOf(b) ? 1 : 0));
  }
  if (v && typeof v === 'object') return Object.fromEntries(Object.keys(v).sort().map((k) => [k, normalize(v[k])]));
  return v;
}
