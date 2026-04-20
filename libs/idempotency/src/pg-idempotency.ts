import { Kysely } from 'kysely';
import { IIdempotency, IdempotencyRecord } from './idempotency.interface.js';

interface IdempotencyTable {
  key: string;
  scope: string;
  response_payload: any | null;
  status: 'PENDING' | 'COMPLETED' | 'FAILED';
  created_at: Date;
}

interface Database {
  idempotency_records: IdempotencyTable;
}

export class PgIdempotency implements IIdempotency {
  constructor(private db: Kysely<Database>) {}

  async tryAcquire(key: string, scope: string): Promise<boolean> {
    try {
      await this.db
        .insertInto('idempotency_records')
        .values({
          key,
          scope,
          status: 'PENDING',
          response_payload: null,
          created_at: new Date(),
        })
        .execute();
      return true;
    } catch (error: any) {
      if (error.code === '23505') { // Unique violation
        return false;
      }
      throw error;
    }
  }

  async complete(key: string, scope: string, response?: any): Promise<void> {
    await this.db
      .updateTable('idempotency_records')
      .set({
        status: 'COMPLETED',
        response_payload: response ? JSON.stringify(response) : null,
      })
      .where('key', '=', key)
      .where('scope', '=', scope)
      .execute();
  }

  async fail(key: string, scope: string): Promise<void> {
    await this.db
      .deleteFrom('idempotency_records')
      .where('key', '=', key)
      .where('scope', '=', scope)
      .where('status', '=', 'PENDING')
      .execute();
  }

  async getRecord(key: string, scope: string): Promise<IdempotencyRecord | null> {
    const record = await this.db
      .selectFrom('idempotency_records')
      .selectAll()
      .where('key', '=', key)
      .where('scope', '=', scope)
      .executeTakeFirst();

    if (!record) return null;

    return {
      ...record,
      response_payload: typeof record.response_payload === 'string' 
        ? JSON.parse(record.response_payload) 
        : record.response_payload,
    };
  }
}
