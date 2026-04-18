# Mini Kafka — Distributed Message Broker

A distributed message broker built from scratch in TypeScript, implementing core Kafka concepts: partitioned topics, consumer groups, offset tracking, at-least-once delivery, and write-ahead logging.

## Architecture

```
Producers
    │
    ▼
┌─────────────────────────────────────┐
│           BROKER (TCP Server)        │
│                                     │
│  TopicManager                       │
│  ├── Topic: payments (3 partitions) │
│  ├── Topic: events   (3 partitions) │
│  └── Topic: notifications (2 parts) │
│                                     │
│  PartitionLog (per partition)        │
│  ├── Append-only message log        │
│  ├── Write-ahead log (WAL)          │
│  ├── CRC32 integrity checking       │
│  └── Binary search by offset       │
│                                     │
│  OffsetManager                      │
│  └── Per consumer-group offsets     │
│                                     │
│  ConsumerGroupManager               │
│  ├── Group membership               │
│  ├── Partition rebalancing          │
│  └── Heartbeat tracking             │
└─────────────────────────────────────┘
    │
    ▼
Consumers (grouped, parallel)
```

## Quick Start

```bash
npm install

# Terminal 1: Start broker
npm run broker

# Terminal 2: Start consumer
npm run consumer payments my-group

# Terminal 3: Produce messages
npm run producer payments 100

# Benchmark
npm run bench
```

## Key Concepts Implemented

### Partitioning
Messages with the same key always go to the same partition (FNV-1a hash). This guarantees ordering per key — critical for payment events where all events for a user must be processed in order.

### Write-Ahead Log (WAL)
Every message is written to disk before acknowledging the producer. This ensures durability — if the broker crashes, messages are recovered from the log file on restart.

### Consumer Groups
Multiple consumers in the same group cooperate to consume a topic. Each partition is consumed by exactly one consumer at a time. If a consumer dies, partitions are rebalanced to surviving consumers.

### Offset Tracking
Each consumer group independently tracks its position in each partition. Group A can be at offset 100 while Group B is at offset 50, both reading from the same partition.

### At-Least-Once Delivery
Messages are delivered at least once. Consumers commit offsets only after processing, so if a consumer crashes mid-processing, messages are redelivered.

## Interview Talking Points

**"What was the hardest part to build?"**
The offset management system — making sure consumer groups could independently track their position while the log was being written concurrently by producers required careful synchronization.

**"How does partitioning work?"**
I use FNV-1a hash of the message key modulo the number of partitions. Same key always maps to the same partition, guaranteeing ordering for keyed messages.

**"How do you handle consumer failures?"**
Consumers send heartbeats every 10 seconds. If no heartbeat for 30 seconds, the consumer is considered dead and a rebalance is triggered to redistribute its partitions.

**"What's the difference between log end offset and high watermark?"**
Log end offset is the next offset to be written. High watermark is the highest offset that's been fully replicated. Consumers should only read up to the high watermark to avoid reading uncommitted data.

**"How does recovery work?"**
On startup, the broker replays the write-ahead log file to rebuild in-memory state. Each message has a CRC32 checksum — corrupted messages are detected and skipped.

## Benchmark Results

```
Produce throughput: ~15,000 msg/sec (single broker, local)
Consume throughput: ~20,000 msg/sec
Payload size: ~100 bytes
```

## What Real Kafka Does Differently

| Feature | Mini Kafka | Real Kafka |
|---------|-----------|------------|
| Storage | In-memory + WAL file | Segmented log files |
| Protocol | JSON over TCP | Binary protocol |
| Replication | Not implemented | Full ISR replication |
| Compression | None | GZIP, Snappy, LZ4 |
| ZooKeeper/KRaft | None | KRaft (new) |
| Throughput | ~15k msg/sec | ~1M+ msg/sec |

## Stack
Node.js · TypeScript · TCP Sockets · Write-Ahead Log · CRC32 · Consumer Groups · Docker
