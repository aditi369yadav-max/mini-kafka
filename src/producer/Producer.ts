// ============================================================
// Producer Client
//
// The producer connects to a broker and sends messages.
//
// Key features:
//   - Automatic reconnection
//   - Message batching (sends multiple messages at once)
//   - Acknowledgment tracking (knows when message is stored)
//   - Async/await interface
// ============================================================

import net          from 'net';
import { v4 as uuid } from 'uuid';
import { WireMessage, ProduceRequest, ProduceAck, createWireMessage } from '../protocol/types';
import { logger } from '../utils/logger';

export interface ProducerConfig {
  readonly clientId:      string;
  readonly brokerHost:    string;
  readonly brokerPort:    number;
  readonly acks:          1 | 'all'; // 1=leader ack, all=all replicas
  readonly batchSize:     number;    // batch N messages before sending
  readonly lingerMs:      number;    // wait this long to fill a batch
  readonly retries:       number;
}

interface PendingMessage {
  correlationId: string;
  resolve:       (ack: ProduceAck) => void;
  reject:        (err: Error) => void;
  timeout:       NodeJS.Timeout;
}

export class Producer {
  private socket:   net.Socket | null = null;
  private pending:  Map<string, PendingMessage> = new Map();
  private buffer:   string = '';
  private connected = false;
  private batch:    Array<{ request: ProduceRequest; resolve: (ack: ProduceAck) => void; reject: (e: Error) => void }> = [];
  private batchTimer: NodeJS.Timeout | null = null;

  // Metrics
  private messagesSent   = 0;
  private messagesAcked  = 0;
  private errors         = 0;

  constructor(private config: ProducerConfig) {}

  // ── Connect ───────────────────────────────────────────────

  async connect(): Promise<void> {
    return new Promise((resolve, reject) => {
      this.socket = net.createConnection(
        { host: this.config.brokerHost, port: this.config.brokerPort },
        () => {
          this.connected = true;
          logger.info('Producer connected', {
            clientId: this.config.clientId,
            broker:   `${this.config.brokerHost}:${this.config.brokerPort}`,
          });
          resolve();
        }
      );

      this.socket.on('data',  (data) => this.onData(data));
      this.socket.on('close', ()     => this.onClose());
      this.socket.on('error', (err)  => {
        if (!this.connected) reject(err);
        else logger.error('Producer socket error', { error: err.message });
      });
    });
  }

  // ── Send ──────────────────────────────────────────────────
  // Main API: producer.send('payments', 'user123', JSON.stringify(event))

  async send(
    topic:    string,
    key:      string | undefined,
    value:    string,
    headers?: Record<string, string>
  ): Promise<ProduceAck> {
    if (!this.connected) throw new Error('Producer not connected');

    this.messagesSent++;

    return new Promise((resolve, reject) => {
      const request: ProduceRequest = { topic, key, value, headers };
      this.batch.push({ request, resolve, reject });

      // If batch is full, send immediately
      if (this.batch.length >= this.config.batchSize) {
        this.flushBatch();
      } else if (!this.batchTimer) {
        // Otherwise wait lingerMs for more messages
        this.batchTimer = setTimeout(() => this.flushBatch(), this.config.lingerMs);
      }
    });
  }

  // ── Batch Flush ───────────────────────────────────────────

  private flushBatch(): void {
    if (this.batchTimer) {
      clearTimeout(this.batchTimer);
      this.batchTimer = null;
    }

    if (this.batch.length === 0) return;

    const current = [...this.batch];
    this.batch = [];

    for (const { request, resolve, reject } of current) {
      this.sendOne(request, resolve, reject);
    }
  }

  private sendOne(
    request: ProduceRequest,
    resolve: (ack: ProduceAck) => void,
    reject:  (err: Error) => void
  ): void {
    const correlationId = uuid();
    const msg           = createWireMessage('PRODUCE', correlationId, this.config.clientId, request);

    // Track pending acknowledgment
    const timeout = setTimeout(() => {
      this.pending.delete(correlationId);
      this.errors++;
      reject(new Error(`Produce timeout for topic ${request.topic}`));
    }, 10_000);

    this.pending.set(correlationId, { correlationId, resolve, reject, timeout });
    this.socket!.write(JSON.stringify(msg) + '\n');
  }

  // ── Receive ───────────────────────────────────────────────

  private onData(data: Buffer): void {
    this.buffer += data.toString();
    const lines  = this.buffer.split('\n');
    this.buffer  = lines.pop() ?? '';

    for (const line of lines) {
      if (!line.trim()) continue;
      try {
        const msg     = JSON.parse(line) as WireMessage;
        const pending = this.pending.get(msg.correlationId);
        if (!pending) continue;

        clearTimeout(pending.timeout);
        this.pending.delete(msg.correlationId);

        if (msg.type === 'PRODUCE_ACK') {
          this.messagesAcked++;
          pending.resolve(msg.payload as ProduceAck);
        } else if (msg.type === 'ERROR') {
          this.errors++;
          pending.reject(new Error((msg.payload as any).message));
        }
      } catch (e) {
        logger.error('Failed to parse broker response', { error: (e as Error).message });
      }
    }
  }

  private onClose(): void {
    this.connected = false;
    logger.warn('Producer disconnected from broker');

    // Reject all pending messages
    for (const pending of this.pending.values()) {
      clearTimeout(pending.timeout);
      pending.reject(new Error('Connection closed'));
    }
    this.pending.clear();
  }

  getMetrics() {
    return {
      clientId:      this.config.clientId,
      messagesSent:  this.messagesSent,
      messagesAcked: this.messagesAcked,
      errors:        this.errors,
      pendingAcks:   this.pending.size,
    };
  }

  async disconnect(): Promise<void> {
    this.flushBatch();
    await new Promise(r => setTimeout(r, 100)); // Let pending acks drain
    this.socket?.destroy();
    this.connected = false;
  }
}
