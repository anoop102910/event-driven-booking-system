import { Kysely, sql } from 'kysely';
import { DomainEvent, UUID, OptimisticLockError } from '@booking-system/common';
import { IEventStore } from './event-store.interface.js';

interface EventStoreTable {
  id: string;
  aggregate_id: string;
  aggregate_version: number;
  type: string;
  payload: any;
  metadata: any;
  created_at: Date;
}

interface Database {
  events: EventStoreTable;
}

export class PgEventStore implements IEventStore {
  constructor(private db: Kysely<Database>) {}

  async saveEvents(aggregateId: UUID, events: DomainEvent[], expectedVersion: number): Promise<void> {
    await this.db.transaction().execute(async (trx) => {
      // Check for optimistic lock conflict
      const lastEvent = await trx
        .selectFrom('events')
        .select('aggregate_version')
        .where('aggregate_id', '=', aggregateId)
        .orderBy('aggregate_version', 'desc')
        .limit(1)
        .executeTakeFirst();

      const currentVersion = lastEvent?.aggregate_version ?? 0;
      if (currentVersion !== expectedVersion) {
        throw new OptimisticLockError(
          `Aggregate ${aggregateId} version conflict. Expected ${expectedVersion} but got ${currentVersion}`
        );
      }

      // Insert new events
      await trx
        .insertInto('events')
        .values(
          events.map((event) => ({
            id: event.eventId,
            aggregate_id: event.aggregateId,
            aggregate_version: event.aggregateVersion,
            type: event.type,
            payload: JSON.stringify(event.payload),
            metadata: JSON.stringify(event.metadata),
            created_at: new Date(),
          }))
        )
        .execute();
    });
  }

  async getEvents(aggregateId: UUID): Promise<DomainEvent[]> {
    const rows = await this.db
      .selectFrom('events')
      .selectAll()
      .where('aggregate_id', '=', aggregateId)
      .orderBy('aggregate_version', 'asc')
      .execute();

    return rows.map((row) => ({
      eventId: row.id,
      aggregateId: row.aggregate_id,
      aggregateVersion: row.aggregate_version,
      type: row.type,
      payload: typeof row.payload === 'string' ? JSON.parse(row.payload) : row.payload,
      metadata: typeof row.metadata === 'string' ? JSON.parse(row.metadata) : row.metadata,
    }));
  }
}
