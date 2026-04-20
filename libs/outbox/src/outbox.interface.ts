import { UUID } from '@booking-system/common';

export type OutboxStatus = 'PENDING' | 'PUBLISHED' | 'FAILED';

export interface OutboxMessage {
  id: UUID;
  topic: string;
  payload: any;
  metadata: any;
  status: OutboxStatus;
  retry_count: number;
  created_at: Date;
}

export interface IOutbox {
  insert(topic: string, payload: any, metadata: any): Promise<void>;
  getPending(limit: number): Promise<OutboxMessage[]>;
  markAsPublished(id: UUID): Promise<void>;
  markAsFailed(id: UUID, error: string): Promise<void>;
}
