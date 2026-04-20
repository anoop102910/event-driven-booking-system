import { UUID } from '../types/index.js';

export interface Command<TPayload = any> {
  commandId: UUID;
  idempotencyKey: string;
  type: string;
  payload: TPayload;
}

export abstract class BaseCommand<TPayload = any> implements Command<TPayload> {
  abstract type: string;
  
  constructor(
    public readonly commandId: UUID,
    public readonly idempotencyKey: string,
    public readonly payload: TPayload
  ) {}
}
