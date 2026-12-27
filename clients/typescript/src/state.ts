// The guild state an instance keeps: guilds, channels, roles and active
// threads, merged from the events it consumes and the snapshots it fetches
// from dgw (GET /dgw/v1/guilds). Mirrors internal/cache.
//
// Every object remembers the position ("epoch-seq", x-dgw-pos) of its last
// change, and the highest position wins. Events are consumed first and
// snapshots fetched second, so a snapshot may be older than an event
// already applied: deletions are remembered for a while so an older
// snapshot cannot bring the object back.

import type { APIChannel, APIGuild, APIRole, APIThreadChannel, APIVoiceState } from 'discord-api-types/v10';

/** A served object: the position of its last change and its data. */
export interface Entry<T> {
  pos: string;
  data: T;
}

/** One guild as GET /dgw/v1/guilds serves it. */
export interface GuildSnapshot {
  id: string;
  unavailable?: boolean;
  /** Position of the last change dgw applied to the guild. */
  asOf: string;
  guild: Entry<Omit<APIGuild, 'channels' | 'roles' | 'threads'>>;
  channels: Entry<APIChannel>[];
  roles: Entry<APIRole>[];
  threads: Entry<APIThreadChannel>[];
  /** Who is in voice; missing while dgw doesn't know it. Not kept current by GuildState. */
  voiceStates?: Entry<APIVoiceState>[];
}

/** A guild in the state. */
export interface CachedGuild {
  id: string;
  unavailable: boolean;
  /** The guild object without its channels, roles, threads, members or presences. */
  data: Omit<APIGuild, 'channels' | 'roles' | 'threads'>;
  channels: ReadonlyMap<string, APIChannel>;
  roles: ReadonlyMap<string, APIRole>;
  /** Active threads only. */
  threads: ReadonlyMap<string, APIThreadChannel>;
}

type Kind = 'channels' | 'roles' | 'threads';
const kinds: readonly Kind[] = ['channels', 'roles', 'threads'];

interface Slot {
  pos: string;
  data: any;
}

interface GuildSlots {
  base?: Slot;
  unavailable: boolean;
  last?: string;
  channels: Map<string, Slot>;
  roles: Map<string, Slot>;
  threads: Map<string, Slot>;
}

/** The events that change the state. Instances that keep it must receive them. */
export const STATE_EVENTS = [
  'GUILD_CREATE',
  'GUILD_UPDATE',
  'GUILD_DELETE',
  'CHANNEL_CREATE',
  'CHANNEL_UPDATE',
  'CHANNEL_DELETE',
  'GUILD_ROLE_CREATE',
  'GUILD_ROLE_UPDATE',
  'GUILD_ROLE_DELETE',
  'THREAD_CREATE',
  'THREAD_UPDATE',
  'THREAD_DELETE',
  'THREAD_LIST_SYNC',
  'STAGE_INSTANCE_CREATE',
  'STAGE_INSTANCE_UPDATE',
  'STAGE_INSTANCE_DELETE',
  'CHANNEL_PINS_UPDATE',
] as const;

/**
 * Events that keep more guild fields current, applied when received. They
 * need intents a bot may not want, so `cache: true` does not ask for them:
 * emojis, stickers and soundboard sounds need GUILD_EXPRESSIONS, scheduled
 * events GUILD_SCHEDULED_EVENTS and member_count GUILD_MEMBERS. Without
 * them those fields keep their GUILD_CREATE value.
 */
export const EXTRA_STATE_EVENTS = [
  'GUILD_EMOJIS_UPDATE',
  'GUILD_STICKERS_UPDATE',
  'GUILD_SCHEDULED_EVENT_CREATE',
  'GUILD_SCHEDULED_EVENT_UPDATE',
  'GUILD_SCHEDULED_EVENT_DELETE',
  'GUILD_SOUNDBOARD_SOUND_CREATE',
  'GUILD_SOUNDBOARD_SOUND_UPDATE',
  'GUILD_SOUNDBOARD_SOUND_DELETE',
  'GUILD_SOUNDBOARD_SOUNDS_UPDATE',
  'GUILD_MEMBER_ADD',
  'GUILD_MEMBER_REMOVE',
] as const;

/** Guild fields stored apart from the guild object, or not at all. */
const guildParts = ['channels', 'roles', 'threads', 'members', 'presences', 'voice_states'];

/** Compares two positions: negative if a is before b. */
export function comparePositions(a: string, b: string): number {
  const [ae = 0, as = 0] = a.split('-').map(Number);
  const [be = 0, bs = 0] = b.split('-').map(Number);
  return ae !== be ? ae - be : as - bs;
}

const later = (a: string | undefined, b: string) => (a === undefined || comparePositions(a, b) < 0 ? b : a);

/** The partition (0 to n-1) a guild's events go to; mirrors broker.Slot. */
export function guildPartition(guildId: string, partitions: number): number {
  return Number((BigInt(guildId) >> 22n) % 64n) % partitions;
}

export class GuildState {
  private readonly guilds = new Map<string, GuildSlots>();
  // Deleted objects ("kind:id", "guild:id") with the deletion's position.
  private readonly tombstones = new Map<string, { pos: string; at: number }>();
  private readonly keepMs: number;
  private readonly now: () => number;

  constructor(options: { tombstoneMs?: number; now?: () => number } = {}) {
    this.keepMs = options.tombstoneMs ?? 10 * 60_000;
    this.now = options.now ?? Date.now;
  }

  /** A guild, once its GUILD_CREATE or snapshot has been applied. */
  get(id: string): CachedGuild | undefined {
    const g = this.guilds.get(id);
    if (!g?.base) return undefined;
    const view = <T>(m: Map<string, Slot>) => new Map<string, T>([...m].map(([k, v]) => [k, v.data as T]));
    return {
      id,
      unavailable: g.unavailable,
      data: g.base.data,
      channels: view<APIChannel>(g.channels),
      roles: view<APIRole>(g.roles),
      threads: view<APIThreadChannel>(g.threads),
    };
  }

  /** IDs of the guilds in the state. */
  ids(): string[] {
    return [...this.guilds].filter(([, g]) => g.base).map(([id]) => id);
  }

  /** Forgets guilds, e.g. of a partition this instance no longer consumes. */
  drop(keep: (guildId: string) => boolean) {
    for (const id of [...this.guilds.keys()]) if (!keep(id)) this.guilds.delete(id);
  }

  /** Applies a snapshot fetched from dgw. */
  applySnapshot(s: GuildSnapshot) {
    const dead = this.tombstone(`guild:${s.id}`);
    if (dead && comparePositions(dead, s.asOf) >= 0) return; // left after the snapshot
    const g = this.guild(s.id);
    this.put(g, 'base', s.id, s.guild.pos, s.guild.data);
    if (g.last === undefined || comparePositions(s.asOf, g.last) >= 0) g.unavailable = !!s.unavailable;
    for (const kind of kinds) {
      const listed = new Set<string>();
      for (const e of s[kind] as Entry<{ id: string }>[]) {
        listed.add(e.data.id);
        this.put(g, kind, e.data.id, e.pos, e.data);
      }
      // Missing from the snapshot and not newer than it: deleted.
      for (const [id, slot] of g[kind]) {
        if (!listed.has(id) && comparePositions(slot.pos, s.asOf) <= 0) g[kind].delete(id);
      }
    }
    g.last = later(g.last, s.asOf);
    this.sweep();
  }

  /** Applies a consumed event at its position (meta.position). */
  applyEvent(name: string, data: any, pos: string | undefined) {
    if (!pos || data === null || typeof data !== 'object') return;
    switch (name) {
      case 'GUILD_CREATE': {
        const { channels = [], roles = [], threads = [], members, presences, voice_states, ...base } = data;
        void members, void presences, void voice_states;
        const e = (o: unknown) => ({ pos, data: o });
        this.applySnapshot({
          id: data.id, unavailable: false, asOf: pos, guild: e(base) as GuildSnapshot['guild'],
          channels: channels.map(e), roles: roles.map(e), threads: threads.map(e),
        });
        return;
      }
      case 'GUILD_UPDATE': {
        // GUILD_UPDATE lacks the fields only GUILD_CREATE has (joined_at,
        // member_count, stage_instances...): merge, keeping those.
        const update = { ...data };
        for (const f of guildParts) delete update[f];
        const g = this.guild(data.id);
        if (this.put(g, 'base', data.id, pos, { ...g.base?.data, ...update })) g.unavailable = false;
        g.last = later(g.last, pos);
        return;
      }
      case 'GUILD_EMOJIS_UPDATE':
      case 'GUILD_STICKERS_UPDATE':
      case 'GUILD_SOUNDBOARD_SOUNDS_UPDATE': {
        const field = { GUILD_EMOJIS_UPDATE: 'emojis', GUILD_STICKERS_UPDATE: 'stickers' }[name as string] ?? 'soundboard_sounds';
        this.editBase(data.guild_id, pos, (b) => ({ ...b, [field]: data[field] }));
        return;
      }
      case 'STAGE_INSTANCE_CREATE':
      case 'STAGE_INSTANCE_UPDATE':
      case 'STAGE_INSTANCE_DELETE':
        this.listItem(data, pos, 'stage_instances', 'id', name.endsWith('DELETE'));
        return;
      case 'GUILD_SCHEDULED_EVENT_CREATE':
      case 'GUILD_SCHEDULED_EVENT_UPDATE':
      case 'GUILD_SCHEDULED_EVENT_DELETE':
        this.listItem(data, pos, 'guild_scheduled_events', 'id', name.endsWith('DELETE'));
        return;
      case 'GUILD_SOUNDBOARD_SOUND_CREATE':
      case 'GUILD_SOUNDBOARD_SOUND_UPDATE':
      case 'GUILD_SOUNDBOARD_SOUND_DELETE':
        this.listItem(data, pos, 'soundboard_sounds', 'sound_id', name.endsWith('DELETE'));
        return;
      case 'GUILD_MEMBER_ADD':
      case 'GUILD_MEMBER_REMOVE': {
        const delta = name === 'GUILD_MEMBER_ADD' ? 1 : -1;
        this.editBase(data.guild_id, pos, (b) =>
          typeof b.member_count === 'number' ? { ...b, member_count: Math.max(b.member_count + delta, 0) } : b,
        );
        return;
      }
      case 'CHANNEL_PINS_UPDATE': {
        const g = data.guild_id ? this.guilds.get(data.guild_id) : undefined;
        if (!g) return;
        for (const kind of ['channels', 'threads'] as const) {
          const cur = g[kind].get(data.channel_id);
          if (cur && comparePositions(cur.pos, pos) < 0) {
            g[kind].set(data.channel_id, { pos, data: { ...cur.data, last_pin_timestamp: data.last_pin_timestamp ?? null } });
          }
        }
        g.last = later(g.last, pos);
        return;
      }
      case 'GUILD_DELETE': {
        const g = this.guilds.get(data.id);
        if (data.unavailable) {
          if (g) g.unavailable = true;
          return;
        }
        if (g?.base && comparePositions(g.base.pos, pos) > 0) return;
        this.guilds.delete(data.id);
        this.bury(`guild:${data.id}`, pos);
        return;
      }
      case 'CHANNEL_CREATE':
      case 'CHANNEL_UPDATE':
        if (data.guild_id) this.put(this.guild(data.guild_id), 'channels', data.id, pos, data);
        return;
      case 'CHANNEL_DELETE': {
        if (!data.guild_id) return;
        const g = this.guild(data.guild_id);
        this.del(g, 'channels', data.id, pos);
        for (const [id, t] of g.threads) if (t.data.parent_id === data.id) this.del(g, 'threads', id, pos);
        return;
      }
      case 'GUILD_ROLE_CREATE':
      case 'GUILD_ROLE_UPDATE':
        this.put(this.guild(data.guild_id), 'roles', data.role.id, pos, data.role);
        return;
      case 'GUILD_ROLE_DELETE':
        this.del(this.guild(data.guild_id), 'roles', data.role_id, pos);
        return;
      case 'THREAD_CREATE':
      case 'THREAD_UPDATE': {
        const g = this.guild(data.guild_id);
        if (data.thread_metadata?.archived) this.del(g, 'threads', data.id, pos);
        else this.put(g, 'threads', data.id, pos, data);
        return;
      }
      case 'THREAD_DELETE':
        this.del(this.guild(data.guild_id), 'threads', data.id, pos);
        return;
      case 'THREAD_LIST_SYNC': {
        const g = this.guild(data.guild_id);
        const parents: string[] | undefined = data.channel_ids;
        const listed = new Set<string>((data.threads ?? []).map((t: { id: string }) => t.id));
        for (const [id, t] of g.threads) {
          if (!listed.has(id) && (!parents || parents.includes(t.data.parent_id))) this.del(g, 'threads', id, pos);
        }
        for (const t of data.threads ?? []) this.put(g, 'threads', t.id, pos, t);
        g.last = later(g.last, pos);
        return;
      }
    }
  }

  /** Changes the guild object of a guild already in the state. */
  private editBase(guildId: string, pos: string, edit: (base: any) => any) {
    const g = this.guilds.get(guildId);
    if (!g?.base) return; // its snapshot or GUILD_CREATE brings it
    this.put(g, 'base', guildId, pos, edit(g.base.data));
  }

  /** Adds, replaces or deletes an object in a list field of the guild object. */
  private listItem(data: any, pos: string, field: string, idField: string, remove: boolean) {
    this.editBase(data.guild_id, pos, (b) => {
      const list: any[] = (b[field] ?? []).filter((o: any) => o[idField] !== data[idField]);
      if (!remove) list.push(data);
      return { ...b, [field]: list };
    });
  }

  private guild(id: string): GuildSlots {
    let g = this.guilds.get(id);
    if (!g) {
      // Events may come before the guild's snapshot: keep them.
      g = { unavailable: false, channels: new Map(), roles: new Map(), threads: new Map() };
      this.guilds.set(id, g);
    }
    return g;
  }

  /** Sets an object unless the state has a newer version or deletion. */
  private put(g: GuildSlots, kind: Kind | 'base', id: string, pos: string, data: unknown): boolean {
    const cur = kind === 'base' ? g.base : g[kind].get(id);
    if (cur && comparePositions(cur.pos, pos) >= 0) return false;
    const dead = this.tombstone(`${kind}:${id}`);
    if (dead && comparePositions(dead, pos) >= 0) return false;
    if (kind === 'base') g.base = { pos, data };
    else g[kind].set(id, { pos, data });
    g.last = later(g.last, pos);
    return true;
  }

  private del(g: GuildSlots, kind: Kind, id: string, pos: string) {
    const cur = g[kind].get(id);
    g.last = later(g.last, pos);
    if (cur && comparePositions(cur.pos, pos) > 0) return;
    g[kind].delete(id);
    this.bury(`${kind}:${id}`, pos);
  }

  private bury(key: string, pos: string) {
    const prev = this.tombstones.get(key);
    this.tombstones.set(key, { pos: later(prev?.pos, pos), at: this.now() });
  }

  private tombstone(key: string): string | undefined {
    const t = this.tombstones.get(key);
    if (!t) return undefined;
    if (this.now() - t.at > this.keepMs) {
      this.tombstones.delete(key);
      return undefined;
    }
    return t.pos;
  }

  private sweep() {
    const now = this.now();
    for (const [k, t] of this.tombstones) if (now - t.at > this.keepMs) this.tombstones.delete(k);
  }
}
