// ============================================================
// Partitioner — Routes Messages to Partitions
//
// This is one of Kafka's most important concepts.
// When a producer sends a message, it needs to decide
// which partition to send it to.
//
// Three strategies:
//   1. Key-based — same key ALWAYS goes to same partition
//      (guarantees ordering per key — critical for payments)
//   2. Round-robin — distribute evenly across partitions
//      (maximizes throughput)
//   3. Random — random partition each time
//
// Real Kafka uses Murmur2 hash. We use FNV-1a (simpler, fast).
// ============================================================

export type PartitionStrategy = 'key-hash' | 'round-robin' | 'random';

export class Partitioner {
  private roundRobinCounters = new Map<string, number>();

  // ── Key-Based Partitioning ────────────────────────────────
  // Same key → same partition, always.
  // Critical for use cases like: all events for user_123
  // must go to the same partition so they're processed in order.

  private keyHash(key: string, numPartitions: number): number {
    // FNV-1a hash — fast, good distribution
    let hash = 0x811c9dc5;
    for (let i = 0; i < key.length; i++) {
      hash ^= key.charCodeAt(i);
      hash = (hash * 0x01000193) >>> 0; // unsigned 32-bit
    }
    return Math.abs(hash) % numPartitions;
  }

  // ── Round Robin ───────────────────────────────────────────
  // Cycles through partitions: 0, 1, 2, 0, 1, 2...
  // Maximizes even distribution and throughput.

  private roundRobin(topic: string, numPartitions: number): number {
    const current = this.roundRobinCounters.get(topic) ?? 0;
    this.roundRobinCounters.set(topic, (current + 1) % numPartitions);
    return current % numPartitions;
  }

  // ── Main Entry Point ──────────────────────────────────────

  getPartition(
    topic:         string,
    key:           string | undefined,
    numPartitions: number,
    strategy:      PartitionStrategy = 'key-hash'
  ): number {
    if (numPartitions <= 0) throw new Error('numPartitions must be > 0');

    // If key provided, always use key hash (overrides strategy)
    // This guarantees ordering for keyed messages
    if (key !== undefined && key !== null && key !== '') {
      return this.keyHash(key, numPartitions);
    }

    switch (strategy) {
      case 'key-hash':
      case 'round-robin':
        return this.roundRobin(topic, numPartitions);
      case 'random':
        return Math.floor(Math.random() * numPartitions);
      default:
        return this.roundRobin(topic, numPartitions);
    }
  }
}

// ── Consumer Group Rebalancer ─────────────────────────────────
//
// When consumers join or leave a group, partitions need to be
// redistributed. This is called "rebalancing."
//
// Example: 3 partitions, 2 consumers
//   Consumer A → partitions [0, 1]
//   Consumer B → partitions [2]
//
// If Consumer C joins: rebalance
//   Consumer A → partition [0]
//   Consumer B → partition [1]
//   Consumer C → partition [2]

export interface ConsumerAssignment {
  readonly consumerId:  string;
  readonly partitions:  number[];
}

export const rebalancePartitions = (
  partitions:  number[],
  consumerIds: string[]
): ConsumerAssignment[] => {
  if (consumerIds.length === 0) return [];

  const sorted     = [...consumerIds].sort(); // deterministic order
  const assignments = sorted.map(id => ({ consumerId: id, partitions: [] as number[] }));

  // Round-robin assignment
  partitions.forEach((partition, idx) => {
    assignments[idx % sorted.length].partitions.push(partition);
  });

  return assignments;
};
