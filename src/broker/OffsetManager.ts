// ============================================================
// Offset Manager
//
// This is what allows multiple consumer groups to independently
// read from the same topic at different positions.
//
// Think of offsets like bookmarks in a book.
// Each consumer group has its own bookmark per partition.
//
// Group A might be at offset 100
// Group B might be at offset 50
// Both reading from the same partition independently.
//
// Real Kafka stores offsets in a special internal topic: __consumer_offsets
// We store them in memory + a JSON file for persistence.
// ============================================================

import fs   from 'fs';
import path from 'path';
import { logger } from '../utils/logger';

// Key: `${groupId}:${topic}:${partition}`
type OffsetKey = string;

export class OffsetManager {
  private offsets  = new Map<OffsetKey, number>();
  private filePath: string;
  private dirty    = false;

  constructor(dataDir: string) {
    this.filePath = path.join(dataDir, 'offsets.json');
    this.load();

    // Persist offsets every 5 seconds (like Kafka's auto.commit.interval)
    setInterval(() => this.persist(), 5000);
  }

  private key(groupId: string, topic: string, partition: number): OffsetKey {
    return `${groupId}:${topic}:${partition}`;
  }

  // ── Commit Offset ─────────────────────────────────────────
  // Consumer says: "I've processed everything up to offset N"

  commit(groupId: string, topic: string, partition: number, offset: number): void {
    const k       = this.key(groupId, topic, partition);
    const current = this.offsets.get(k) ?? -1;

    // Only advance — never go backwards
    if (offset > current) {
      this.offsets.set(k, offset);
      this.dirty = true;
      logger.debug('Offset committed', { groupId, topic, partition, offset });
    }
  }

  // ── Get Offset ────────────────────────────────────────────
  // What offset should this consumer start reading from?

  get(groupId: string, topic: string, partition: number): number {
    const k = this.key(groupId, topic, partition);
    return this.offsets.get(k) ?? 0; // Start from beginning if no offset
  }

  // ── Get All Offsets For a Group ───────────────────────────

  getGroupOffsets(groupId: string): Array<{ topic: string; partition: number; offset: number }> {
    const result = [];
    const prefix = `${groupId}:`;

    for (const [key, offset] of this.offsets.entries()) {
      if (key.startsWith(prefix)) {
        const parts     = key.split(':');
        const topic     = parts[1];
        const partition = parseInt(parts[2]);
        result.push({ topic, partition, offset });
      }
    }
    return result;
  }

  // ── Lag Calculation ───────────────────────────────────────
  // Lag = how many messages behind is this consumer?
  // High lag = consumer can't keep up with producers

  getLag(
    groupId:      string,
    topic:        string,
    partition:    number,
    logEndOffset: number
  ): number {
    const committed = this.get(groupId, topic, partition);
    return Math.max(0, logEndOffset - committed);
  }

  // ── Persistence ───────────────────────────────────────────

  private persist(): void {
    if (!this.dirty) return;
    try {
      const data: Record<string, number> = {};
      for (const [k, v] of this.offsets.entries()) data[k] = v;
      fs.writeFileSync(this.filePath, JSON.stringify(data, null, 2));
      this.dirty = false;
    } catch (e: any) {
      logger.error('Failed to persist offsets', { error: e.message });
    }
  }

  private load(): void {
    try {
      if (!fs.existsSync(this.filePath)) return;
      const data = JSON.parse(fs.readFileSync(this.filePath, 'utf8'));
      for (const [k, v] of Object.entries(data)) {
        this.offsets.set(k, v as number);
      }
      logger.info(`Loaded ${this.offsets.size} committed offsets from disk`);
    } catch (e: any) {
      logger.error('Failed to load offsets', { error: e.message });
    }
  }
}
