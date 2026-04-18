// ============================================================
// Broker — The Core of Mini Kafka
//
// The broker is a TCP server that:
//   1. Accepts connections from producers and consumers
//   2. Routes produce requests to the right partition
//   3. Serves fetch requests to consumers
//   4. Manages consumer group membership
//   5. Tracks offsets
//
// Real Kafka runs many brokers. We support a 3-broker cluster.
// ============================================================

import net          from 'net';
import { v4 as uuid } from 'uuid';
import { TopicManager }         from './TopicManager';
import { OffsetManager }        from './OffsetManager';
import { ConsumerGroupManager } from './ConsumerGroupManager';
import { Partitioner }          from './Partitioner';
import {
  WireMessage, ProduceRequest, FetchRequest,
  CommitOffsetRequest, GetOffsetRequest,
  CreateTopicRequest, ProduceAck, FetchResponse,
  MetadataResponse, BrokerInfo, createWireMessage,
} from '../protocol/types';
import { logger } from '../utils/logger';
import path from 'path';
import fs   from 'fs';

export interface BrokerConfig {
  readonly id:       number;
  readonly host:     string;
  readonly port:     number;
  readonly dataDir:  string;
  readonly peers:    BrokerInfo[]; // other brokers in cluster
}

export class Broker {
  private server:       net.Server;
  private topics:       TopicManager;
  private offsets:      OffsetManager;
  private groups:       ConsumerGroupManager;
  private partitioner:  Partitioner;
  private connections:  Map<string, net.Socket> = new Map();

  // Metrics
  private messagesProduced = 0;
  private messagesFetched  = 0;
  private bytesIn          = 0;
  private startTime        = Date.now();

  constructor(private config: BrokerConfig) {
    const dataDir = path.join(config.dataDir, `broker-${config.id}`);
    if (!fs.existsSync(dataDir)) fs.mkdirSync(dataDir, { recursive: true });

    this.topics      = new TopicManager(config.id, dataDir);
    this.offsets     = new OffsetManager(dataDir);
    this.partitioner = new Partitioner();
    this.groups      = new ConsumerGroupManager(
      (topic) => this.topics.getNumPartitions(topic)
    );

    this.server = net.createServer(socket => this.handleConnection(socket));

    // Pre-create default topics
    this.topics.createTopic({ name: 'payments',      numPartitions: 3, replicationFactor: 1, retentionMs: 604800000 });
    this.topics.createTopic({ name: 'events',         numPartitions: 3, replicationFactor: 1, retentionMs: 604800000 });
    this.topics.createTopic({ name: 'notifications',  numPartitions: 2, replicationFactor: 1, retentionMs: 86400000  });

    // Log metrics every 30 seconds
    setInterval(() => this.logMetrics(), 30_000);
  }

  // ── Start ─────────────────────────────────────────────────

  start(): Promise<void> {
    return new Promise((resolve, reject) => {
      this.server.listen(this.config.port, this.config.host, () => {
        logger.info(`Broker ${this.config.id} started`, {
          host: this.config.host,
          port: this.config.port,
        });
        resolve();
      });
      this.server.on('error', reject);
    });
  }

  // ── Handle Connection ─────────────────────────────────────

  private handleConnection(socket: net.Socket): void {
    const connId = uuid();
    this.connections.set(connId, socket);

    logger.debug('Client connected', { connId, remote: socket.remoteAddress });

    let buffer = '';

    socket.on('data', (data) => {
      buffer += data.toString();

      // Messages are newline-delimited JSON
      const lines = buffer.split('\n');
      buffer = lines.pop() ?? ''; // Keep incomplete line

      for (const line of lines) {
        if (!line.trim()) continue;
        try {
          const msg = JSON.parse(line) as WireMessage;
          this.handleMessage(msg, socket);
        } catch (e) {
          logger.error('Failed to parse message', { error: (e as Error).message });
        }
      }
    });

    socket.on('close', () => {
      this.connections.delete(connId);
      logger.debug('Client disconnected', { connId });
    });

    socket.on('error', (err) => {
      logger.error('Socket error', { connId, error: err.message });
      this.connections.delete(connId);
    });
  }

  // ── Route Message ─────────────────────────────────────────

  private handleMessage(msg: WireMessage, socket: net.Socket): void {
    switch (msg.type) {
      case 'PRODUCE':        return this.handleProduce(msg, socket);
      case 'FETCH':          return this.handleFetch(msg, socket);
      case 'COMMIT_OFFSET':  return this.handleCommitOffset(msg, socket);
      case 'GET_OFFSET':     return this.handleGetOffset(msg, socket);
      case 'CREATE_TOPIC':   return this.handleCreateTopic(msg, socket);
      case 'LIST_TOPICS':    return this.handleListTopics(msg, socket);
      case 'METADATA':       return this.handleMetadata(msg, socket);
      case 'HEARTBEAT':      return this.handleHeartbeat(msg, socket);
      default:
        this.send(socket, createWireMessage('ERROR', msg.correlationId, 'broker', {
          code: 'UNKNOWN_REQUEST', message: `Unknown message type: ${msg.type}`
        }));
    }
  }

  // ── Produce ───────────────────────────────────────────────

  private handleProduce(msg: WireMessage, socket: net.Socket): void {
    const req = msg.payload as ProduceRequest;

    // Determine partition
    const numPartitions = this.topics.getNumPartitions(req.topic) || 3;
    const partition     = this.partitioner.getPartition(req.topic, req.key, numPartitions);

    // Append to log
    const offset = this.topics.append(req.topic, partition, req.key, req.value, req.headers);

    this.messagesProduced++;
    this.bytesIn += req.value.length;

    const ack: ProduceAck = { topic: req.topic, partition, offset, timestamp: Date.now() };
    this.send(socket, createWireMessage('PRODUCE_ACK', msg.correlationId, 'broker', ack));
  }

  // ── Fetch ─────────────────────────────────────────────────

  private handleFetch(msg: WireMessage, socket: net.Socket): void {
    const req = msg.payload as FetchRequest;

    // Get committed offset if not specified
    const startOffset = req.offset >= 0
      ? req.offset
      : this.offsets.get(req.groupId, req.topic, req.partition);

    const log = this.topics.getPartition(req.topic, req.partition);
    if (!log) {
      this.send(socket, createWireMessage('ERROR', msg.correlationId, 'broker', {
        code: 'UNKNOWN_TOPIC_OR_PARTITION',
        message: `Topic ${req.topic} partition ${req.partition} not found`
      }));
      return;
    }

    const messages = log.read(startOffset, req.maxMessages);
    this.messagesFetched += messages.length;

    const response: FetchResponse = {
      topic:          req.topic,
      partition:      req.partition,
      messages,
      nextOffset:     startOffset + messages.length,
      highWatermark:  log.getHighWatermark(),
    };

    this.send(socket, createWireMessage('FETCH_RESPONSE', msg.correlationId, 'broker', response));
  }

  // ── Offset Management ─────────────────────────────────────

  private handleCommitOffset(msg: WireMessage, socket: net.Socket): void {
    const req = msg.payload as CommitOffsetRequest;
    this.offsets.commit(req.groupId, req.topic, req.partition, req.offset);
    this.send(socket, createWireMessage('OFFSET_RESPONSE', msg.correlationId, 'broker', { success: true }));
  }

  private handleGetOffset(msg: WireMessage, socket: net.Socket): void {
    const req    = msg.payload as GetOffsetRequest;
    const offset = this.offsets.get(req.groupId, req.topic, req.partition);
    this.send(socket, createWireMessage('OFFSET_RESPONSE', msg.correlationId, 'broker', {
      groupId: req.groupId, topic: req.topic, partition: req.partition, offset
    }));
  }

  // ── Topic Management ──────────────────────────────────────

  private handleCreateTopic(msg: WireMessage, socket: net.Socket): void {
    const req = msg.payload as CreateTopicRequest;
    this.topics.createTopic({ name: req.topic, numPartitions: req.numPartitions, replicationFactor: req.replicationFactor, retentionMs: 7 * 24 * 60 * 60 * 1000 });
    this.send(socket, createWireMessage('TOPIC_CREATED', msg.correlationId, 'broker', { topic: req.topic }));
  }

  private handleListTopics(msg: WireMessage, socket: net.Socket): void {
    const topics = this.topics.listTopics();
    this.send(socket, createWireMessage('TOPICS_LIST', msg.correlationId, 'broker', { topics }));
  }

  // ── Metadata ─────────────────────────────────────────────

  private handleMetadata(msg: WireMessage, socket: net.Socket): void {
    const topics    = this.topics.listTopics();
    const response: MetadataResponse = {
      brokers: [{ id: this.config.id, host: this.config.host, port: this.config.port }, ...this.config.peers],
      topics:  topics.map(t => ({
        topic:      t.name,
        partitions: t.partitions.map(p => ({
          partitionId: p.partitionId,
          leaderId:    this.config.id,
          replicas:    [this.config.id],
          isr:         [this.config.id],
        })),
      })),
    };
    this.send(socket, createWireMessage('METADATA_RESPONSE', msg.correlationId, 'broker', response));
  }

  // ── Heartbeat ─────────────────────────────────────────────

  private handleHeartbeat(msg: WireMessage, socket: net.Socket): void {
    const { groupId, memberId } = msg.payload as any;
    this.groups.heartbeat(groupId, memberId);
    this.send(socket, createWireMessage('HEARTBEAT_ACK', msg.correlationId, 'broker', { alive: true }));
  }

  // ── Send ──────────────────────────────────────────────────

  private send(socket: net.Socket, msg: WireMessage): void {
    try {
      socket.write(JSON.stringify(msg) + '\n');
    } catch (e) {
      logger.error('Failed to send message', { error: (e as Error).message });
    }
  }

  // ── Metrics ───────────────────────────────────────────────

  private logMetrics(): void {
    const uptimeSeconds = (Date.now() - this.startTime) / 1000;
    logger.info('Broker metrics', {
      brokerId:         this.config.id,
      messagesProduced: this.messagesProduced,
      messagesFetched:  this.messagesFetched,
      bytesIn:          this.bytesIn,
      connections:      this.connections.size,
      msgPerSec:        Math.round(this.messagesProduced / uptimeSeconds),
    });
  }

  getMetrics() {
    return {
      brokerId:         this.config.id,
      messagesProduced: this.messagesProduced,
      messagesFetched:  this.messagesFetched,
      bytesIn:          this.bytesIn,
      connections:      this.connections.size,
      topics:           this.topics.listTopics(),
      groups:           this.groups.listGroups(),
    };
  }

  stop(): Promise<void> {
    return new Promise(resolve => {
      this.topics.close();
      this.server.close(() => {
        logger.info(`Broker ${this.config.id} stopped`);
        resolve();
      });
    });
  }
}
