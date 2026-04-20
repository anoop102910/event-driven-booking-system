import { Kysely } from 'kysely';
import { UUID, BaseError } from '@booking-system/common';
import { IOutbox, OutboxMessage, OutboxStatus } from './outbox.interface.js';
import { v4 as uuidv4 } from 'uuid';

interface OutboxTable {
  id: string;
  topic: string;
  payload: any;
  metadata: any;
  status: OutboxStatus;
  retry_count: number;
  error_message: string | null;
  created_at: Date;
}

interface Database {
  outbox_messages: OutboxTable;
}

export class PgOutbox implements IOutbox {
  constructor(private db: Kysely<Database>) {}

  async insert(topic: string, payload: any, metadata: any): Promise<void> {
    await this.db
      .insertInto('outbox_messages')
      .values({
        id: uuidv4(),
        topic,
        payload: JSON.stringify(payload),
        metadata: JSON.stringify(metadata),
        status: 'PENDING',
        retry_count: 0,
        error_message: null,
        created_at: new Date(),
      })
      .execute();
  }

  async getPending(limit: number): Promise<OutboxMessage[]> {
    const rows = await this.db
      .selectFrom('outbox_messages')
      .selectAll()
      .where('status', '=', 'PENDING')
      .orderBy('created_at', 'asc')
      .limit(limit)
      .forUpdate()
      .skipLocked()
      .execute();

    return rows.map((row) => ({
      ...row,
      id: row.id as UUID,
      payload: typeof row.payload === 'string' ? JSON.parse(row.payload) : row.payload,
      metadata: typeof row.metadata === 'string' ? JSON.parse(row.metadata) : row.metadata,
    }));
  }

  async markAsPublished(id: UUID): Promise<void> {
    await this.db
      .updateTable('outbox_messages')
      .set({
        status: 'PUBLISHED',
        error_message: null,
      })
      .where('id', '=', id)
      .execute();
  }

  async markAsFailed(id: UUID, error: string): Promise<void> {
    await this.db
      .updateTable('outbox_messages')
      .set((eb) => ({
        status: 'FAILED',
        error_message: error,
        retry_count: eb.bxp('retry_count', '+', 1),
      }))
      .where('id', '=', id)
      .execute();
  }
}
