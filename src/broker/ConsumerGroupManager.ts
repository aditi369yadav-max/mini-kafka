// ============================================================
// Consumer Group Manager
//
// A consumer group is a set of consumers that cooperate
// to consume a topic. Each partition is consumed by exactly
// ONE consumer in the group at a time.
//
// This gives you:
//   - Parallelism: multiple consumers process different partitions
//   - Fault tolerance: if one consumer dies, rebalance kicks in
//   - Exactly-once processing per group: no duplicate processing
//
// States a group goes through:
//   EMPTY → PREPARING_REBALANCE → COMPLETING_REBALANCE → STABLE → DEAD
// ============================================================

import { EventEmitter }        from 'events';
import { rebalancePartitions } from './Partitioner';
import { logger }              from '../utils/logger';

export type GroupState =
  | 'EMPTY'
  | 'PREPARING_REBALANCE'
  | 'STABLE'
  | 'DEAD';

export interface ConsumerMember {
  readonly memberId:     string;
  readonly clientId:     string;
  readonly topics:       string[];
  lastHeartbeat:         number;
}

export interface GroupInfo {
  readonly groupId:      string;
  readonly state:        GroupState;
  readonly members:      ConsumerMember[];
  readonly assignments:  Record<string, number[]>; // memberId → partitions
}

export class ConsumerGroupManager extends EventEmitter {
  // groupId → members
  private groups     = new Map<string, Map<string, ConsumerMember>>();
  private groupState = new Map<string, GroupState>();
  private assignments = new Map<string, Map<string, number[]>>(); // groupId → memberId → partitions

  // Session timeout: if no heartbeat in 30s, consumer is dead
  private readonly SESSION_TIMEOUT_MS  = 30_000;
  private readonly REBALANCE_DELAY_MS  = 3_000;

  constructor(private topicPartitions: (topic: string) => number) {
    super();
    // Check for dead consumers every 10 seconds
    setInterval(() => this.checkHeartbeats(), 10_000);
  }

  // ── Join Group ────────────────────────────────────────────
  // Consumer calls this to join a group

  joinGroup(
    groupId:  string,
    memberId: string,
    clientId: string,
    topics:   string[]
  ): void {
    if (!this.groups.has(groupId)) {
      this.groups.set(groupId,      new Map());
      this.groupState.set(groupId,  'EMPTY');
      this.assignments.set(groupId, new Map());
    }

    const members = this.groups.get(groupId)!;
    members.set(memberId, { memberId, clientId, topics, lastHeartbeat: Date.now() });

    logger.info('Consumer joined group', { groupId, memberId, topics });

    // Trigger rebalance when membership changes
    this.triggerRebalance(groupId);
  }

  // ── Leave Group ───────────────────────────────────────────

  leaveGroup(groupId: string, memberId: string): void {
    const members = this.groups.get(groupId);
    if (!members) return;

    members.delete(memberId);
    logger.info('Consumer left group', { groupId, memberId });

    if (members.size === 0) {
      this.groupState.set(groupId, 'EMPTY');
    } else {
      this.triggerRebalance(groupId);
    }
  }

  // ── Heartbeat ─────────────────────────────────────────────
  // Consumers send heartbeats to prove they're alive

  heartbeat(groupId: string, memberId: string): boolean {
    const member = this.groups.get(groupId)?.get(memberId);
    if (!member) return false;

    (member as any).lastHeartbeat = Date.now();
    return true;
  }

  // ── Get Assignment ────────────────────────────────────────
  // Which partitions should this consumer read from?

  getAssignment(groupId: string, memberId: string): number[] {
    return this.assignments.get(groupId)?.get(memberId) ?? [];
  }

  // ── Rebalance ─────────────────────────────────────────────

  private triggerRebalance(groupId: string): void {
    this.groupState.set(groupId, 'PREPARING_REBALANCE');
    logger.info('Rebalance triggered', { groupId });

    // Wait a bit to collect all join requests before rebalancing
    setTimeout(() => this.doRebalance(groupId), this.REBALANCE_DELAY_MS);
  }

  private doRebalance(groupId: string): void {
    const members = this.groups.get(groupId);
    if (!members || members.size === 0) return;

    // Collect all topics this group is subscribed to
    const allTopics = new Set<string>();
    for (const member of members.values()) {
      member.topics.forEach(t => allTopics.add(t));
    }

    const groupAssignments = new Map<string, number[]>();

    // Assign partitions for each topic
    for (const topic of allTopics) {
      const numPartitions = this.topicPartitions(topic);
      const partitionIds  = Array.from({ length: numPartitions }, (_, i) => i);
      const memberIds     = Array.from(members.keys());

      const assignment = rebalancePartitions(partitionIds, memberIds);

      for (const { consumerId, partitions } of assignment) {
        const existing = groupAssignments.get(consumerId) ?? [];
        groupAssignments.set(consumerId, [...existing, ...partitions]);
      }
    }

    this.assignments.set(groupId, groupAssignments);
    this.groupState.set(groupId, 'STABLE');

    logger.info('Rebalance complete', {
      groupId,
      members:     members.size,
      assignments: Object.fromEntries(groupAssignments),
    });

    this.emit('rebalance', { groupId, assignments: Object.fromEntries(groupAssignments) });
  }

  // ── Heartbeat Checker ─────────────────────────────────────

  private checkHeartbeats(): void {
    const now = Date.now();

    for (const [groupId, members] of this.groups.entries()) {
      const dead: string[] = [];

      for (const [memberId, member] of members.entries()) {
        if (now - member.lastHeartbeat > this.SESSION_TIMEOUT_MS) {
          dead.push(memberId);
          logger.warn('Consumer session expired', { groupId, memberId });
        }
      }

      if (dead.length > 0) {
        dead.forEach(id => members.delete(id));
        if (members.size > 0) this.triggerRebalance(groupId);
      }
    }
  }

  // ── Get Group Info ────────────────────────────────────────

  getGroupInfo(groupId: string): GroupInfo | null {
    const members = this.groups.get(groupId);
    if (!members) return null;

    return {
      groupId,
      state:       this.groupState.get(groupId) ?? 'EMPTY',
      members:     Array.from(members.values()),
      assignments: Object.fromEntries(this.assignments.get(groupId) ?? new Map()),
    };
  }

  listGroups(): GroupInfo[] {
    return Array.from(this.groups.keys())
      .map(id => this.getGroupInfo(id))
      .filter(Boolean) as GroupInfo[];
  }
}
