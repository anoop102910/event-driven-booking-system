import { Kysely } from 'kysely';
import { UUID, BusinessRuleViolationError } from '@booking-system/common';
import { IOutbox } from '@booking-system/outbox';
import { IIdempotency } from '@booking-system/idempotency';
import { TOPICS } from '@booking-system/kafka';

export interface LockSeatsCommand {
  bookingId: UUID;
  seatIds: UUID[];
}

export class LockSeatsHandler {
  constructor(
    private db: Kysely<any>,
    private outbox: IOutbox,
    private idempotency: IIdempotency
  ) {}

  async handle(command: LockSeatsCommand, idempotencyKey: string): Promise<void> {
    const isAcquired = await this.idempotency.tryAcquire(idempotencyKey, 'inventory.lock-seats');
    if (!isAcquired) {
      const record = await this.idempotency.getRecord(idempotencyKey, 'inventory.lock-seats');
      if (record?.status === 'COMPLETED') return;
      throw new Error('Operation in progress');
    }

    try {
      await this.db.transaction().execute(async (trx) => {
        // Atomic update with check for AVAILABILITY
        const updateResult = await trx
          .updateTable('seats')
          .set({
            status: 'LOCKED',
            booking_id: command.bookingId,
            version: (eb: any) => eb.bxp('version', '+', 1),
          })
          .where('id', 'in', command.seatIds)
          .where('status', '=', 'AVAILABLE')
          .executeTakeFirst();

        const affectedRows = Number(updateResult.numUpdatedRows);

        if (affectedRows !== command.seatIds.length) {
          // Idempotency check: are they already locked by the SAME bookingId?
          const alreadyLocked = await trx
            .selectFrom('seats')
            .select('id')
            .where('id', 'in', command.seatIds)
            .where('booking_id', '=', command.bookingId)
            .where('status', '=', 'LOCKED')
            .execute();

          if (alreadyLocked.length === command.seatIds.length) {
            // Already locked by us, safe to emit success (idempotent retry)
            await this.outbox.insert(TOPICS.INVENTORY.EVENTS, {
              type: 'SeatsLocked',
              payload: { bookingId: command.bookingId, seatIds: command.seatIds },
            }, { timestamp: new Date().toISOString() });
          } else {
            // Some seats are taken by others
            await this.outbox.insert(TOPICS.INVENTORY.EVENTS, {
              type: 'SeatsLockFailed',
              payload: { bookingId: command.bookingId, seatIds: command.seatIds, reason: 'SEATS_UNAVAILABLE' },
            }, { timestamp: new Date().toISOString() });
          }
        } else {
          // Success
          await this.outbox.insert(TOPICS.INVENTORY.EVENTS, {
            type: 'SeatsLocked',
            payload: { bookingId: command.bookingId, seatIds: command.seatIds },
          }, { timestamp: new Date().toISOString() });
        }
      });

      await this.idempotency.complete(idempotencyKey, 'inventory.lock-seats');
    } catch (error) {
      await this.idempotency.fail(idempotencyKey, 'inventory.lock-seats');
      throw error;
    }
  }
}
