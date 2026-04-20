import { Kysely } from 'kysely';
import { UUID } from '@booking-system/common';
import { PgEventStore } from '@booking-system/event-store';
import { PgOutbox } from '@booking-system/outbox';
import { PaymentAggregate } from '../../domain/aggregates/payment.aggregate.js';
import { TOPICS } from '@booking-system/kafka';

export class PaymentRepository {
  private eventStore: PgEventStore;
  private outbox: PgOutbox;

  constructor(private db: Kysely<any>) {
    this.eventStore = new PgEventStore(db);
    this.outbox = new PgOutbox(db);
  }

  async save(aggregate: PaymentAggregate): Promise<void> {
    const uncommittedEvents = aggregate.getUncommittedEvents();
    if (uncommittedEvents.length === 0) return;

    await this.db.transaction().execute(async (trx) => {
      const trxEventStore = new PgEventStore(trx);
      await trxEventStore.saveEvents(aggregate.id, uncommittedEvents, aggregate.version);

      const trxOutbox = new PgOutbox(trx);
      for (const event of uncommittedEvents) {
        await trxOutbox.insert(TOPICS.PAYMENT.EVENTS, event, event.metadata);
      }

      aggregate.clearEvents();
    });
  }

  async getById(id: UUID): Promise<PaymentAggregate | null> {
    const events = await this.eventStore.getEvents(id);
    if (events.length === 0) return null;

    const aggregate = new PaymentAggregate(id);
    aggregate.rehydrate(events);
    return aggregate;
  }

  async getByBookingId(bookingId: UUID): Promise<PaymentAggregate | null> {
    // This is tricky with pure ES. Usually we'd have a secondary index or projection.
    // For simplicity, we'll assume we know the paymentId or use a simple projection query.
    return null; // Placeholder
  }
}
