import { UUID, Metadata } from '../types/index.js';

export interface DomainEvent<TPayload = any> {
  eventId: UUID;
  aggregateId: UUID;
  aggregateVersion: number;
  type: string;
  payload: TPayload;
  metadata: Metadata;
}

export abstract class BaseEvent<TPayload = any> implements DomainEvent<TPayload> {
  abstract type: string;
  
  constructor(
    public readonly eventId: UUID,
    public readonly aggregateId: UUID,
    public readonly aggregateVersion: number,
    public readonly payload: TPayload,
    public readonly metadata: Metadata
  ) {}
}
