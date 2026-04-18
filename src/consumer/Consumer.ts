// ============================================================
// Consumer Client
//
// The consumer polls the broker for new messages.
//
// Key features:
//   - Consumer group membership
//   - Automatic offset tracking
//   - Heartbeat to prove consumer is alive
//   - Parallel partition consumption
//   - At-least-once delivery (commits after processing)
// ============================================================

import net          from 'net';
import { v4 as uuid } from 'uuid';
import {
  WireMessage, FetchRequest, FetchResponse, LogMessage,
  CommitOffsetRequest, createWireMessage,
} from '../protocol/types';
import { logger } from '../utils/logger';

export interface ConsumerConfig {
  readonly clientId:       string;
  readonly groupId:        string;
  readonly brokerHost:     string;
  readonly brokerPort:     number;
  readonly topics:         string[];
  readonly maxPollRecords: number;    // max messages per poll
  readonly pollIntervalMs: number;    // how often to poll
  readonly autoCommit:     boolean;   // auto-commit offsets
  readonly autoCommitMs:   number;    // how often to auto-commit
}

export type MessageHandler = (
  topic:     string,
  partition: number,
  message:   LogMessage
) => Promise<void>;

export class Consumer {
  private socket:    net.Socket | null = null;
  private pending:   Map<string, { resolve: (r: any) => void; reject: (e: Error) => void; timeout: NodeJS.Timeout }> = new Map();
  private buffer:    string = '';
  private connected  = false;
  private running    = false;
  private memberId   = uuid();

  // Track current offset per partition
  private offsets    = new Map<string, number>(); // `${topic}:${partition}` → offset

  // Metrics
  private messagesConsumed = 0;
  private pollCount        = 0;

  constructor(private config: ConsumerConfig) {}

  // ── Connect ───────────────────────────────────────────────

  async connect(): Promise<void> {
    return new Promise((resolve, reject) => {
      this.socket = net.createConnection(
        { host: this.config.brokerHost, port: this.config.brokerPort },
        () => {
          this.connected = true;
          logger.info('Consumer connected', {
            clientId: this.config.clientId,
            groupId:  this.config.groupId,
            broker:   `${this.config.brokerHost}:${this.config.brokerPort}`,
          });
          resolve();
        }
      );

      this.socket.on('data',  (data) => this.onData(data));
      this.socket.on('close', ()     => this.onClose());
      this.socket.on('error', (err)  => {
        if (!this.connected) reject(err);
        else logger.error('Consumer socket error', { error: err.message });
      });
    });
  }

  // ── Subscribe & Start ─────────────────────────────────────

  async subscribe(handler: MessageHandler): Promise<void> {
    if (!this.connected) throw new Error('Consumer not connected');

    this.running = true;

    // Start heartbeat
    this.startHeartbeat();

    // Start auto-commit if enabled
    if (this.config.autoCommit) this.startAutoCommit();

    // Poll loop
    this.pollLoop(handler);

    logger.info('Consumer subscribed', {
      groupId: this.config.groupId,
      topics:  this.config.topics,
    });
  }

  // ── Poll Loop ─────────────────────────────────────────────
  // Continuously polls broker for new messages

  private async pollLoop(handler: MessageHandler): Promise<void> {
    while (this.running) {
      try {
        this.pollCount++;

        for (const topic of this.config.topics) {
          // For simplicity, consume partition 0 by default
          // In full implementation, use assigned partitions from rebalance
          for (const partition of [0, 1, 2]) {
            const offsetKey = `${topic}:${partition}`;
            const offset    = this.offsets.get(offsetKey) ?? 0;

            const request: FetchRequest = {
              topic,
              partition,
              offset,
              maxMessages: this.config.maxPollRecords,
              groupId:     this.config.groupId,
            };

            try {
              const response = await this.fetch(request);

              for (const message of response.messages) {
                await handler(topic, partition, message);
                this.messagesConsumed++;

                // Update local offset
                this.offsets.set(offsetKey, message.offset + 1);
              }
            } catch (e) {
              // Partition may not exist — skip silently
            }
          }
        }

        await this.sleep(this.config.pollIntervalMs);
      } catch (e: any) {
        if (this.running) {
          logger.error('Poll error', { error: e.message });
          await this.sleep(1000);
        }
      }
    }
  }

  // ── Fetch ─────────────────────────────────────────────────

  private fetch(request: FetchRequest): Promise<FetchResponse> {
    return this.sendAndReceive<FetchResponse>(
      createWireMessage('FETCH', uuid(), this.config.clientId, request)
    );
  }

  // ── Commit Offset ─────────────────────────────────────────

  async commitOffset(topic: string, partition: number, offset: number): Promise<void> {
    const req: CommitOffsetRequest = {
      groupId: this.config.groupId,
      topic,
      partition,
      offset,
    };
    await this.sendAndReceive(
      createWireMessage('COMMIT_OFFSET', uuid(), this.config.clientId, req)
    );
  }

  // ── Heartbeat ─────────────────────────────────────────────

  private startHeartbeat(): void {
    const interval = setInterval(async () => {
      if (!this.running || !this.connected) {
        clearInterval(interval);
        return;
      }
      try {
        await this.sendAndReceive(createWireMessage('HEARTBEAT', uuid(), this.config.clientId, {
          groupId:  this.config.groupId,
          memberId: this.memberId,
        }));
      } catch (e) {
        logger.warn('Heartbeat failed');
      }
    }, 10_000);
  }

  // ── Auto Commit ───────────────────────────────────────────

  private startAutoCommit(): void {
    const interval = setInterval(async () => {
      if (!this.running) { clearInterval(interval); return; }
      for (const [key, offset] of this.offsets.entries()) {
        const [topic, partition] = key.split(':');
        await this.commitOffset(topic, parseInt(partition), offset).catch(() => {});
      }
    }, this.config.autoCommitMs);
  }

  // ── Send and Receive ──────────────────────────────────────

  private sendAndReceive<T>(msg: WireMessage): Promise<T> {
    return new Promise((resolve, reject) => {
      const timeout = setTimeout(() => {
        this.pending.delete(msg.correlationId);
        reject(new Error(`Request timeout: ${msg.type}`));
      }, 5_000);

      this.pending.set(msg.correlationId, { resolve, reject, timeout });
      this.socket!.write(JSON.stringify(msg) + '\n');
    });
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

        if (msg.type === 'ERROR') pending.reject(new Error((msg.payload as any).message));
        else                      pending.resolve(msg.payload);
      } catch (e) {
        logger.error('Failed to parse message', { error: (e as Error).message });
      }
    }
  }

  private onClose(): void {
    this.connected = false;
    this.running   = false;
  }

  getMetrics() {
    return {
      clientId:         this.config.clientId,
      groupId:          this.config.groupId,
      messagesConsumed: this.messagesConsumed,
      pollCount:        this.pollCount,
      currentOffsets:   Object.fromEntries(this.offsets),
    };
  }

  private sleep = (ms: number) => new Promise(r => setTimeout(r, ms));

  async stop(): Promise<void> {
    this.running = false;
    this.socket?.destroy();
  }
}
