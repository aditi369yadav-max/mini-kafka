// ============================================================
// Mini Kafka — Wire Protocol
//
// Every message between clients and brokers follows this format.
// This is the "language" our distributed system speaks.
//
// Binary protocol (like real Kafka) would be faster, but we use
// JSON for readability and learning purposes.
// ============================================================

export type MessageType =
  | 'PRODUCE'           // client → broker: publish a message
  | 'PRODUCE_ACK'       // broker → client: message stored
  | 'FETCH'             // client → broker: get messages
  | 'FETCH_RESPONSE'    // broker → client: here are messages
  | 'COMMIT_OFFSET'     // consumer → broker: I processed up to here
  | 'GET_OFFSET'        // consumer → broker: where was I?
  | 'OFFSET_RESPONSE'   // broker → consumer: your current offset
  | 'CREATE_TOPIC'      // admin → broker: create a new topic
  | 'TOPIC_CREATED'     // broker → admin: topic ready
  | 'LIST_TOPICS'       // admin → broker: what topics exist?
  | 'TOPICS_LIST'       // broker → admin: here are all topics
  | 'METADATA'          // client → broker: which broker owns what?
  | 'METADATA_RESPONSE' // broker → client: partition map
  | 'HEARTBEAT'         // consumer → broker: I'm still alive
  | 'HEARTBEAT_ACK'     // broker → consumer: acknowledged
  | 'ERROR';            // broker → client: something went wrong

// Every message on the wire is wrapped in this envelope
export interface WireMessage {
  readonly type:          MessageType;
  readonly correlationId: string;   // matches request to response
  readonly clientId:      string;   // who sent this
  readonly timestamp:     number;
  readonly payload:       unknown;
}

// ── Produce ─────────────────────────────────────────────────

export interface ProduceRequest {
  readonly topic:        string;
  readonly key?:         string;   // used for partition routing
  readonly value:        string;   // message content
  readonly headers?:     Record<string, string>;
}

export interface ProduceAck {
  readonly topic:        string;
  readonly partition:    number;
  readonly offset:       number;   // position in partition log
  readonly timestamp:    number;
}

// ── Fetch ────────────────────────────────────────────────────

export interface FetchRequest {
  readonly topic:        string;
  readonly partition:    number;
  readonly offset:       number;   // start reading from here
  readonly maxMessages:  number;   // max messages to return
  readonly groupId:      string;   // consumer group
}

export interface LogMessage {
  readonly offset:       number;
  readonly key?:         string;
  readonly value:        string;
  readonly headers:      Record<string, string>;
  readonly timestamp:    number;
  readonly checksum:     number;   // CRC32 for data integrity
}

export interface FetchResponse {
  readonly topic:        string;
  readonly partition:    number;
  readonly messages:     LogMessage[];
  readonly nextOffset:   number;
  readonly highWatermark: number;  // highest committed offset
}

// ── Offset Management ─────────────────────────────────────────

export interface CommitOffsetRequest {
  readonly groupId:      string;
  readonly topic:        string;
  readonly partition:    number;
  readonly offset:       number;
}

export interface GetOffsetRequest {
  readonly groupId:      string;
  readonly topic:        string;
  readonly partition:    number;
}

export interface OffsetResponse {
  readonly groupId:      string;
  readonly topic:        string;
  readonly partition:    number;
  readonly offset:       number;
}

// ── Topic Management ──────────────────────────────────────────

export interface CreateTopicRequest {
  readonly topic:            string;
  readonly numPartitions:    number;
  readonly replicationFactor: number;
}

// ── Metadata ─────────────────────────────────────────────────

export interface PartitionMetadata {
  readonly partitionId:  number;
  readonly leaderId:     number;   // which broker is the leader
  readonly replicas:     number[]; // which brokers have copies
  readonly isr:          number[]; // in-sync replicas
}

export interface TopicMetadata {
  readonly topic:        string;
  readonly partitions:   PartitionMetadata[];
}

export interface MetadataResponse {
  readonly brokers:      BrokerInfo[];
  readonly topics:       TopicMetadata[];
}

export interface BrokerInfo {
  readonly id:           number;
  readonly host:         string;
  readonly port:         number;
}

// ── Error ────────────────────────────────────────────────────

export interface ErrorResponse {
  readonly code:         string;
  readonly message:      string;
}

// ── Helpers ───────────────────────────────────────────────────

export const createWireMessage = (
  type:          MessageType,
  correlationId: string,
  clientId:      string,
  payload:       unknown
): WireMessage => ({
  type,
  correlationId,
  clientId,
  timestamp: Date.now(),
  payload,
});

// Simple CRC32 for message integrity checking
export const crc32 = (str: string): number => {
  let crc = 0xFFFFFFFF;
  for (let i = 0; i < str.length; i++) {
    crc ^= str.charCodeAt(i);
    for (let j = 0; j < 8; j++) {
      crc = (crc >>> 1) ^ (crc & 1 ? 0xEDB88320 : 0);
    }
  }
  return (crc ^ 0xFFFFFFFF) >>> 0;
};
