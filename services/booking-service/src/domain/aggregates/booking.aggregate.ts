import { AggregateRoot, UUID, DomainEvent, BaseEvent, Metadata } from '@booking-system/common';
import { v4 as uuidv4 } from 'uuid';

export type BookingStatus = 'INITIATED' | 'CONFIRMED' | 'CANCELLED' | 'EXPIRED';

export class BookingAggregate extends AggregateRoot {
  public status!: BookingStatus;
  public userId!: UUID;
  public seatIds!: UUID[];
  public totalPrice!: number;

  constructor(id: UUID) {
    super(id);
  }

  // Commands
  public static create(userId: UUID, seatIds: UUID[], totalPrice: number): BookingAggregate {
    const id = uuidv4();
    const aggregate = new BookingAggregate(id as UUID);
    aggregate.record(new BookingInitiatedEvent(
      uuidv4() as UUID,
      id as UUID,
      1,
      { userId, seatIds, totalPrice },
      { timestamp: new Date().toISOString() }
    ));
    return aggregate;
  }

  public confirm(): void {
    if (this.status !== 'INITIATED') {
      throw new Error('Can only confirm initiated bookings');
    }
    this.record(new BookingConfirmedEvent(
      uuidv4() as UUID,
      this.id,
      this.version + 1,
      {},
      { timestamp: new Date().toISOString() }
    ));
  }

  public cancel(reason: string): void {
    if (this.status === 'CONFIRMED' || this.status === 'CANCELLED') {
      // Logic might vary, standard is can't cancel confirmed unless specialized
    }
    this.record(new BookingCancelledEvent(
      uuidv4() as UUID,
      this.id,
      this.version + 1,
      { reason },
      { timestamp: new Date().toISOString() }
    ));
  }

  // Apply events
  public apply(event: DomainEvent): void {
    switch (event.type) {
      case 'BookingInitiated':
        this.status = 'INITIATED';
        this.userId = event.payload.userId;
        this.seatIds = event.payload.seatIds;
        this.totalPrice = event.payload.totalPrice;
        break;
      case 'BookingConfirmed':
        this.status = 'CONFIRMED';
        break;
      case 'BookingCancelled':
        this.status = 'CANCELLED';
        break;
      case 'BookingExpired':
        this.status = 'EXPIRED';
        break;
    }
  }
}

// Events
export class BookingInitiatedEvent extends BaseEvent<{ userId: UUID, seatIds: UUID[], totalPrice: number }> {
  type = 'BookingInitiated';
}

export class BookingConfirmedEvent extends BaseEvent<{}> {
  type = 'BookingConfirmed';
}

export class BookingCancelledEvent extends BaseEvent<{ reason: string }> {
  type = 'BookingCancelled';
}

export class BookingExpiredEvent extends BaseEvent<{}> {
  type = 'BookingExpired';
}
