import { DomainEvent } from '../events/base.event.js';
import { UUID } from '../types/index.js';

export abstract class AggregateRoot {
  private _uncommittedEvents: DomainEvent[] = [];
  public version: number = 0;

  constructor(public readonly id: UUID) {}

  protected record(event: DomainEvent): void {
    this._uncommittedEvents.push(event);
    this.apply(event);
  }

  public abstract apply(event: DomainEvent): void;

  public getUncommittedEvents(): DomainEvent[] {
    return [...this._uncommittedEvents];
  }

  public clearEvents(): void {
    this._uncommittedEvents = [];
  }

  public rehydrate(events: DomainEvent[]): void {
    events.forEach(event => {
      this.apply(event);
      this.version = event.aggregateVersion;
    });
  }
}
