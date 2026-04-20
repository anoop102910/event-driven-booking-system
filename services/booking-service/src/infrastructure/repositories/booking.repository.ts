import { Kysely } from 'kysely';
import { UUID } from '@booking-system/common';
import { PgEventStore } from '@booking-system/event-store';
import { PgOutbox } from '@booking-system/outbox';
import { BookingAggregate } from '../../domain/aggregates/booking.aggregate.js';
import { TOPICS } from '@booking-system/kafka';

export class BookingRepository {
  private eventStore: PgEventStore;
  private outbox: PgOutbox;

  constructor(private db: Kysely<any>) {
    this.eventStore = new PgEventStore(db);
    this.outbox = new PgOutbox(db);
  }

  async save(aggregate: BookingAggregate): Promise<void> {
    const uncommittedEvents = aggregate.getUncommittedEvents();
    if (uncommittedEvents.length === 0) return;

    await this.db.transaction().execute(async (trx) => {
      // Save events to Event Store
      const trxEventStore = new PgEventStore(trx);
      await trxEventStore.saveEvents(aggregate.id, uncommittedEvents, aggregate.version);

      // Insert events into Outbox
      const trxOutbox = new PgOutbox(trx);
      for (const event of uncommittedEvents) {
        await trxOutbox.insert(TOPICS.BOOKING.EVENTS, event, event.metadata);
      }

      aggregate.clearEvents();
    });
  }

  async getById(id: UUID): Promise<BookingAggregate | null> {
    const events = await this.eventStore.getEvents(id);
    if (events.length === 0) return null;

    const aggregate = new BookingAggregate(id);
    aggregate.rehydrate(events);
    return aggregate;
  }
}
