export abstract class DomainError extends Error {
  constructor(message: string) {
    super(message);
    this.name = this.constructor.name;
    Object.setPrototypeOf(this, new.target.prototype);
  }
}

export class OptimisticLockError extends DomainError {
  constructor(message: string = 'Optimistic lock conflict') {
    super(message);
  }
}

export class IdempotencyConflictError extends DomainError {
  constructor(message: string = 'Idempotency key already exists with different payload') {
    super(message);
  }
}

export class BusinessRuleViolationError extends DomainError {
  constructor(message: string) {
    super(message);
  }
}
