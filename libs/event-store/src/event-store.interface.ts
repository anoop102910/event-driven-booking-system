import { DomainEvent, UUID } from '@booking-system/common';

export interface IEventStore {
  saveEvents(aggregateId: UUID, events: DomainEvent[], expectedVersion: number): Promise<void>;
  getEvents(aggregateId: UUID): Promise<DomainEvent[]>;
}
