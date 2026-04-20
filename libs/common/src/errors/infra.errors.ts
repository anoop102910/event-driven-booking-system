export abstract class BaseError extends Error {
  constructor(message: string) {
    super(message);
    this.name = this.constructor.name;
    Object.setPrototypeOf(this, new.target.prototype);
  }
}

export class RetryableError extends BaseError {
  constructor(message: string) {
    super(message);
  }
}

export class NonRetryableError extends BaseError {
  constructor(message: string) {
    super(message);
  }
}
