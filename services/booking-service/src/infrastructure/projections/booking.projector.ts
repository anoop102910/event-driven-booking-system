import { Kysely } from 'kysely';
import { DomainEvent } from '@booking-system/common';

interface BookingProjectionTable {
  id: string;
  user_id: string;
  seat_ids: string; // JSON string
  total_price: number;
  status: string;
  version: number;
  updated_at: Date;
}

interface Database {
  booking_projections: BookingProjectionTable;
}

export class BookingProjector {
  constructor(private db: Kysely<Database>) {}

  async handle(event: DomainEvent): Promise<void> {
    await this.db.transaction().execute(async (trx) => {
      // Idempotency check based on version
      const existing = await trx
        .selectFrom('booking_projections')
        .select('version')
        .where('id', '=', event.aggregateId)
        .executeTakeFirst();

      if (existing && existing.version >= event.aggregateVersion) {
        return; // Already processed
      }

      switch (event.type) {
        case 'BookingInitiated':
          await trx
            .insertInto('booking_projections')
            .values({
              id: event.aggregateId,
              user_id: event.payload.userId,
              seat_ids: JSON.stringify(event.payload.seatIds),
              total_price: event.payload.totalPrice,
              status: 'INITIATED',
              version: event.aggregateVersion,
              updated_at: new Date(),
            })
            .execute();
          break;

        case 'BookingConfirmed':
          await trx
            .updateTable('booking_projections')
            .set({
              status: 'CONFIRMED',
              version: event.aggregateVersion,
              updated_at: new Date(),
            })
            .where('id', '=', event.aggregateId)
            .execute();
          break;

        case 'BookingCancelled':
          await trx
            .updateTable('booking_projections')
            .set({
              status: 'CANCELLED',
              version: event.aggregateVersion,
              updated_at: new Date(),
            })
            .where('id', '=', event.aggregateId)
            .execute();
          break;

        case 'BookingExpired':
          await trx
            .updateTable('booking_projections')
            .set({
              status: 'EXPIRED',
              version: event.aggregateVersion,
              updated_at: new Date(),
            })
            .where('id', '=', event.aggregateId)
            .execute();
          break;
      }
    });
  }
}
