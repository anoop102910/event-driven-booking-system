export type UUID = string;
export type Timestamp = string; // ISO8601

export interface Metadata {
  correlationId?: UUID;
  causationId?: UUID;
  userId?: UUID;
  timestamp: Timestamp;
}
