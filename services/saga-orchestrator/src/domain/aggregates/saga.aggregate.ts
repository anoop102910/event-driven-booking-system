import { AggregateRoot, UUID, DomainEvent, BaseEvent } from '@booking-system/common';
import { v4 as uuidv4 } from 'uuid';

export type SagaStatus = 'STARTED' | 'LOCKING_SEATS' | 'PAYMENT_PROCESSING' | 'CONFIRMING' | 'COMPLETED' | 'COMPENSATING' | 'FAILED';

export class SagaAggregate extends AggregateRoot {
  public status!: SagaStatus;
  public bookingId!: UUID;
  public payload!: any;

  constructor(id: UUID) {
    super(id);
  }

  public static start(bookingId: UUID, payload: any): SagaAggregate {
    const id = uuidv4();
    const aggregate = new SagaAggregate(id as UUID);
    aggregate.record(new SagaStartedEvent(
      uuidv4() as UUID,
      id as UUID,
      1,
      { bookingId, payload },
      { timestamp: new Date().toISOString() }
    ));
    return aggregate;
  }

  public transition(status: SagaStatus): void {
    this.record(new SagaStatusChangedEvent(
      uuidv4() as UUID,
      this.id,
      this.version + 1,
      { status },
      { timestamp: new Date().toISOString() }
    ));
  }

  public apply(event: DomainEvent): void {
    switch (event.type) {
      case 'SagaStarted':
        this.status = 'STARTED';
        this.bookingId = event.payload.bookingId;
        this.payload = event.payload.payload;
        break;
      case 'SagaStatusChanged':
        this.status = event.payload.status;
        break;
    }
  }
}

export class SagaStartedEvent extends BaseEvent<{ bookingId: UUID, payload: any }> {
  type = 'SagaStarted';
}

export class SagaStatusChangedEvent extends BaseEvent<{ status: SagaStatus }> {
  type = 'SagaStatusChanged';
}
