import { Kysely } from 'kysely';
import { UUID } from '@booking-system/common';
import { IOutbox } from '@booking-system/outbox';
import { IIdempotency } from '@booking-system/idempotency';
import { TOPICS } from '@booking-system/kafka';

export interface ReleaseSeatsCommand {
  bookingId: UUID;
}

export class ReleaseSeatsHandler {
  constructor(
    private db: Kysely<any>,
    private outbox: IOutbox,
    private idempotency: IIdempotency
  ) {}

  async handle(command: ReleaseSeatsCommand, idempotencyKey: string): Promise<void> {
    const isAcquired = await this.idempotency.tryAcquire(idempotencyKey, 'inventory.release-seats');
    if (!isAcquired) {
      const record = await this.idempotency.getRecord(idempotencyKey, 'inventory.release-seats');
      if (record?.status === 'COMPLETED') return;
      throw new Error('Operation in progress');
    }

    try {
      await this.db.transaction().execute(async (trx) => {
        await trx
          .updateTable('seats')
          .set({
            status: 'AVAILABLE',
            booking_id: null,
            version: (eb: any) => eb.bxp('version', '+', 1),
          })
          .where('booking_id', '=', command.bookingId)
          .execute();

        await this.outbox.insert(TOPICS.INVENTORY.EVENTS, {
          type: 'SeatsReleased',
          payload: { bookingId: command.bookingId },
        }, { timestamp: new Date().toISOString() });
      });

      await this.idempotency.complete(idempotencyKey, 'inventory.release-seats');
    } catch (error) {
      await this.idempotency.fail(idempotencyKey, 'inventory.release-seats');
      throw error;
    }
  }
}
