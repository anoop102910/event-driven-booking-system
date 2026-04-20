import { Kysely } from 'kysely';
import { UUID } from '@booking-system/common';
import { PgEventStore } from '@booking-system/event-store';
import { PgOutbox } from '@booking-system/outbox';
import { SagaAggregate } from '../../domain/aggregates/saga.aggregate.js';
import { TOPICS } from '@booking-system/kafka';

export class SagaRepository {
  private eventStore: PgEventStore;
  private outbox: PgOutbox;

  constructor(private db: Kysely<any>) {
    this.eventStore = new PgEventStore(db);
    this.outbox = new PgOutbox(db);
  }

  async save(aggregate: SagaAggregate): Promise<void> {
    const uncommittedEvents = aggregate.getUncommittedEvents();
    if (uncommittedEvents.length === 0) return;

    await this.db.transaction().execute(async (trx) => {
      const trxEventStore = new PgEventStore(trx);
      await trxEventStore.saveEvents(aggregate.id, uncommittedEvents, aggregate.version);

      const trxOutbox = new PgOutbox(trx);
      for (const event of uncommittedEvents) {
        // Saga events don't strictly need to go to Kafka unless others care,
        // but we'll use outbox if we want to emit commands.
        // Actually, the orch issues COMMANDS, not EVENTS (usually).
      }

      aggregate.clearEvents();
    });
  }

  async getById(id: UUID): Promise<SagaAggregate | null> {
    const events = await this.eventStore.getEvents(id);
    if (events.length === 0) return null;

    const aggregate = new SagaAggregate(id);
    aggregate.rehydrate(events);
    return aggregate;
  }

  async findActiveByBookingId(bookingId: UUID): Promise<SagaAggregate | null> {
    // With ES, this usually needs a small index table (booking_id -> saga_id)
    return null;
  }
}
