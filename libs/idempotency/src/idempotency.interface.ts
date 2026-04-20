export interface IdempotencyRecord {
  key: string;
  scope: string;
  response_payload: any | null;
  status: 'PENDING' | 'COMPLETED' | 'FAILED';
  created_at: Date;
}

export interface IIdempotency {
  tryAcquire(key: string, scope: string): Promise<boolean>;
  complete(key: string, scope: string, response?: any): Promise<void>;
  fail(key: string, scope: string): Promise<void>;
  getRecord(key: string, scope: string): Promise<IdempotencyRecord | null>;
}
