// ============================================================
// Partition Log — Core Storage Engine
//
// This is the heart of Kafka. A partition is an ordered,
// immutable sequence of messages. Once written, messages
// are never modified — only appended.
//
// Real Kafka stores this on disk as segment files.
// We use an in-memory array + append-only file for durability.
//
// Key concepts:
//   offset  — position of a message in the log (0, 1, 2, ...)
//   high watermark — highest committed (fully replicated) offset
//   log end offset — next offset to be written
// ============================================================

import fs   from 'fs';
import path from 'path';
import { LogMessage, crc32 } from '../protocol/types';
import { logger } from '../utils/logger';

export interface PartitionConfig {
  readonly topic:          string;
  readonly partitionId:    number;
  readonly brokerId:       number;
  readonly dataDir:        string;
  readonly maxSegmentSize: number; // bytes before rolling new segment
  readonly retentionMs:    number; // how long to keep messages
}

export class PartitionLog {
  private messages:       LogMessage[]  = [];
  private logEndOffset:   number        = 0;
  private highWatermark:  number        = 0;
  private logFile:        string;
  private writeStream:    fs.WriteStream;

  constructor(private config: PartitionConfig) {
    const dir = path.join(
      config.dataDir,
      `${config.topic}-${config.partitionId}`
    );
    if (!fs.existsSync(dir)) fs.mkdirSync(dir, { recursive: true });

    this.logFile     = path.join(dir, '00000000.log');
    this.writeStream = fs.createWriteStream(this.logFile, { flags: 'a' });

    // Recover from disk on startup
    this.recover();

    logger.debug(`Partition log initialized`, {
      topic:       config.topic,
      partition:   config.partitionId,
      messages:    this.messages.length,
      logEndOffset: this.logEndOffset,
    });
  }

  // ── Append ─────────────────────────────────────────────────
  // The ONLY write operation — Kafka logs are append-only.
  // Returns the offset assigned to this message.

  append(key: string | undefined, value: string, headers: Record<string, string> = {}): number {
    const offset    = this.logEndOffset;
    const timestamp = Date.now();
    const checksum  = crc32(value);

    const message: LogMessage = {
      offset,
      key,
      value,
      headers,
      timestamp,
      checksum,
    };

    // Write to memory
    this.messages.push(message);
    this.logEndOffset++;

    // Write to disk (WAL — Write Ahead Log pattern)
    // This ensures durability even if process crashes
    const line = JSON.stringify(message) + '\n';
    this.writeStream.write(line);

    return offset;
  }

  // ── Read ───────────────────────────────────────────────────
  // Read messages starting from a given offset.
  // This is what consumers call.

  read(fromOffset: number, maxMessages: number = 100): LogMessage[] {
    if (fromOffset >= this.logEndOffset) return [];

    const start = Math.max(0, fromOffset);
    const end   = Math.min(start + maxMessages, this.logEndOffset);

    // Binary search for the start offset (optimization)
    const startIdx = this.findMessageIndex(start);
    if (startIdx === -1) return [];

    return this.messages.slice(startIdx, startIdx + (end - start));
  }

  // ── Offset Management ──────────────────────────────────────

  getLogEndOffset():  number { return this.logEndOffset;  }
  getHighWatermark(): number { return this.highWatermark; }

  // Called when replication confirms message is safe
  advanceHighWatermark(offset: number): void {
    if (offset > this.highWatermark) {
      this.highWatermark = offset;
    }
  }

  // ── Stats ─────────────────────────────────────────────────

  getStats() {
    return {
      topic:         this.config.topic,
      partition:     this.config.partitionId,
      logEndOffset:  this.logEndOffset,
      highWatermark: this.highWatermark,
      messageCount:  this.messages.length,
      sizeBytes:     this.messages.reduce((acc, m) => acc + m.value.length, 0),
    };
  }

  // ── Recovery ──────────────────────────────────────────────
  // On restart, replay the log file to rebuild in-memory state

  private recover(): void {
    if (!fs.existsSync(this.logFile)) return;

    try {
      const lines = fs.readFileSync(this.logFile, 'utf8').split('\n').filter(Boolean);
      for (const line of lines) {
        const msg = JSON.parse(line) as LogMessage;

        // Verify checksum — detect corrupted messages
        const expectedChecksum = crc32(msg.value);
        if (msg.checksum !== expectedChecksum) {
          logger.warn('Corrupted message detected during recovery', {
            offset: msg.offset,
            topic:  this.config.topic,
          });
          continue;
        }

        this.messages.push(msg);
        this.logEndOffset = msg.offset + 1;
      }
      this.highWatermark = this.logEndOffset;
      logger.info(`Recovered partition log`, {
        topic:     this.config.topic,
        partition: this.config.partitionId,
        messages:  this.messages.length,
      });
    } catch (e: any) {
      logger.error('Recovery failed', { error: e.message });
    }
  }

  // Binary search for message by offset
  private findMessageIndex(offset: number): number {
    let lo = 0, hi = this.messages.length - 1;
    while (lo <= hi) {
      const mid = (lo + hi) >> 1;
      if      (this.messages[mid].offset === offset) return mid;
      else if (this.messages[mid].offset <  offset)  lo = mid + 1;
      else                                            hi = mid - 1;
    }
    return lo < this.messages.length ? lo : -1;
  }

  close(): void {
    this.writeStream.end();
  }
}
