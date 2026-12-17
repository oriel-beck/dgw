import assert from 'node:assert/strict';
import { test } from 'node:test';
import { RecentIds } from '../src/dedupe.ts';

test('remembers the most recent ids', () => {
  const r = new RecentIds(3);
  for (const id of ['a', 'b', 'c', 'a', 'd']) r.add(id);
  assert.equal(r.has('a'), false); // oldest, dropped when d arrived
  for (const id of ['b', 'c', 'd']) assert.equal(r.has(id), true);
});

test('size 0 remembers nothing', () => {
  const r = new RecentIds(0);
  r.add('a');
  assert.equal(r.has('a'), false);
});
