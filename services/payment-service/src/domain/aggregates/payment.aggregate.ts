import { AggregateRoot, UUID, DomainEvent, BaseEvent } from '@booking-system/common';
import { v4 as uuidv4 } from 'uuid';

export type PaymentStatus = 'PENDING' | 'PROCESSED' | 'FAILED' | 'REFUNDED';

export class PaymentAggregate extends AggregateRoot {
  public status!: PaymentStatus;
  public bookingId!: UUID;
  public amount!: number;

  constructor(id: UUID) {
    super(id);
  }

  // Commands
  public static initiate(bookingId: UUID, amount: number): PaymentAggregate {
    const id = uuidv4();
    const aggregate = new PaymentAggregate(id as UUID);
    aggregate.record(new PaymentInitiatedEvent(
      uuidv4() as UUID,
      id as UUID,
      1,
      { bookingId, amount },
      { timestamp: new Date().toISOString() }
    ));
    return aggregate;
  }

  public process(): void {
    if (this.status !== 'PENDING') throw new Error('Payment already processed');
    this.record(new PaymentProcessedEvent(
      uuidv4() as UUID,
      this.id,
      this.version + 1,
      {},
      { timestamp: new Date().toISOString() }
    ));
  }

  public fail(reason: string): void {
    if (this.status !== 'PENDING') throw new Error('Cannot fail non-pending payment');
    this.record(new PaymentFailedEvent(
      uuidv4() as UUID,
      this.id,
      this.version + 1,
      { reason },
      { timestamp: new Date().toISOString() }
    ));
  }

  public refund(): void {
    if (this.status !== 'PROCESSED') throw new Error('Can only refund processed payments');
    this.record(new PaymentRefundedEvent(
      uuidv4() as UUID,
      this.id,
      this.version + 1,
      {},
      { timestamp: new Date().toISOString() }
    ));
  }

  // Apply events
  public apply(event: DomainEvent): void {
    switch (event.type) {
      case 'PaymentInitiated':
        this.status = 'PENDING';
        this.bookingId = event.payload.bookingId;
        this.amount = event.payload.amount;
        break;
      case 'PaymentProcessed':
        this.status = 'PROCESSED';
        break;
      case 'PaymentFailed':
        this.status = 'FAILED';
        break;
      case 'PaymentRefunded':
        this.status = 'REFUNDED';
        break;
    }
  }
}

// Events
export class PaymentInitiatedEvent extends BaseEvent<{ bookingId: UUID, amount: number }> {
  type = 'PaymentInitiated';
}

export class PaymentProcessedEvent extends BaseEvent<{}> {
  type = 'PaymentProcessed';
}

export class PaymentFailedEvent extends BaseEvent<{ reason: string }> {
  type = 'PaymentFailed';
}

export class PaymentRefundedEvent extends BaseEvent<{}> {
  type = 'PaymentRefunded';
}
