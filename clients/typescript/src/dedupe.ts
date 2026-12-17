/**
 * Remembers the most recent message IDs, to skip events delivered twice.
 * Delivery is at least once: Discord replays events after a resume and
 * RabbitMQ redelivers unacknowledged ones, always with the same message_id.
 */
export class RecentIds {
  private readonly ids = new Set<string>();
  private readonly size: number;

  constructor(size: number) {
    this.size = size;
  }

  has(id: string): boolean {
    return this.ids.has(id);
  }

  add(id: string): void {
    if (this.size <= 0 || this.ids.has(id)) return;
    this.ids.add(id);
    if (this.ids.size > this.size) {
      // Sets iterate in insertion order: the first is the oldest.
      const oldest = this.ids.values().next().value;
      if (oldest !== undefined) this.ids.delete(oldest);
    }
  }
}
