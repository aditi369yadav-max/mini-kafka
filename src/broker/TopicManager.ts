// ============================================================
// Topic Manager
//
// A topic is a named stream of messages.
// Each topic is divided into partitions.
// Each partition is an ordered, immutable log.
//
// Topics are like database tables.
// Partitions are like shards of that table.
// ============================================================

import { PartitionLog, PartitionConfig } from '../storage/PartitionLog';
import { logger } from '../utils/logger';

export interface TopicConfig {
  readonly name:              string;
  readonly numPartitions:     number;
  readonly replicationFactor: number;
  readonly retentionMs:       number;
}

export interface TopicInfo {
  readonly name:          string;
  readonly numPartitions: number;
  readonly partitions:    PartitionStats[];
}

export interface PartitionStats {
  readonly partitionId:  number;
  readonly logEndOffset: number;
  readonly highWatermark: number;
  readonly messageCount: number;
}

export class TopicManager {
  // Map: topicName → Map: partitionId → PartitionLog
  private topics = new Map<string, Map<number, PartitionLog>>();
  private configs = new Map<string, TopicConfig>();

  constructor(
    private brokerId: number,
    private dataDir:  string
  ) {}

  // ── Create Topic ──────────────────────────────────────────

  createTopic(config: TopicConfig): void {
    if (this.topics.has(config.name)) {
      logger.warn(`Topic already exists: ${config.name}`);
      return;
    }

    const partitions = new Map<number, PartitionLog>();

    for (let i = 0; i < config.numPartitions; i++) {
      const partConfig: PartitionConfig = {
        topic:          config.name,
        partitionId:    i,
        brokerId:       this.brokerId,
        dataDir:        this.dataDir,
        maxSegmentSize: 1024 * 1024 * 100, // 100MB
        retentionMs:    config.retentionMs,
      };
      partitions.set(i, new PartitionLog(partConfig));
    }

    this.topics.set(config.name,  partitions);
    this.configs.set(config.name, config);

    logger.info(`Topic created`, {
      topic:      config.name,
      partitions: config.numPartitions,
      brokerId:   this.brokerId,
    });
  }

  // ── Get Partition ─────────────────────────────────────────

  getPartition(topic: string, partitionId: number): PartitionLog | null {
    return this.topics.get(topic)?.get(partitionId) ?? null;
  }

  // ── Topic Exists ──────────────────────────────────────────

  topicExists(topic: string): boolean {
    return this.topics.has(topic);
  }

  getTopicConfig(topic: string): TopicConfig | null {
    return this.configs.get(topic) ?? null;
  }

  getNumPartitions(topic: string): number {
    return this.configs.get(topic)?.numPartitions ?? 0;
  }

  // ── List Topics ───────────────────────────────────────────

  listTopics(): TopicInfo[] {
    const result: TopicInfo[] = [];

    for (const [name, partitions] of this.topics.entries()) {
      const partitionStats: PartitionStats[] = [];

      for (const [id, log] of partitions.entries()) {
        const stats = log.getStats();
        partitionStats.push({
          partitionId:   id,
          logEndOffset:  stats.logEndOffset,
          highWatermark: stats.highWatermark,
          messageCount:  stats.messageCount,
        });
      }

      result.push({ name, numPartitions: partitions.size, partitions: partitionStats });
    }

    return result;
  }

  // ── Append Message ────────────────────────────────────────

  append(
    topic:     string,
    partition: number,
    key:       string | undefined,
    value:     string,
    headers:   Record<string, string> = {}
  ): number {
    // Auto-create topic if it doesn't exist (like Kafka's auto.create.topics)
    if (!this.topicExists(topic)) {
      this.createTopic({
        name:              topic,
        numPartitions:     3,
        replicationFactor: 1,
        retentionMs:       7 * 24 * 60 * 60 * 1000, // 7 days
      });
    }

    const log = this.getPartition(topic, partition);
    if (!log) throw new Error(`Partition ${partition} not found for topic ${topic}`);

    return log.append(key, value, headers);
  }

  close(): void {
    for (const partitions of this.topics.values()) {
      for (const log of partitions.values()) {
        log.close();
      }
    }
  }
}
