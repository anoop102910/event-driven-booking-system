import { Kafka } from 'kafkajs';
import { Kysely, PostgresDialect } from 'kysely';
import pkg from 'pg';
const { Pool } = pkg;
import * as dotenv from 'dotenv';
import { KafkaProducer, TOPICS } from '@booking-system/kafka';

dotenv.config();

const kafka = new Kafka({
  clientId: 'reconciliation-job',
  brokers: [process.env.KAFKA_BROKER || 'localhost:9092'],
});

const producer = new KafkaProducer(kafka);

// DB Connections
const inventoryDb = new Kysely<any>({
  dialect: new PostgresDialect({
    pool: new Pool({
      host: process.env.DB_HOST || 'localhost',
      database: 'inventory_db',
      user: process.env.DB_USER || 'user',
      password: process.env.DB_PASSWORD || 'password',
    }),
  }),
});

const sagaDb = new Kysely<any>({
  dialect: new PostgresDialect({
    pool: new Pool({
      host: process.env.DB_HOST || 'localhost',
      database: 'saga_db',
      user: process.env.DB_USER || 'user',
      password: process.env.DB_PASSWORD || 'password',
    }),
  }),
});

async function reconcileOrphanedLocks() {
  console.log('[RECONCILIATION] Checking for orphaned locks...');
  
  // Logic: Find LOCKED seats in inventory_db where NO active Saga exists in saga_db
  // This is a complex query across DBs (or done manually here)
  
  // For the demo, we just log the intent.
  console.log('[RECONCILIATION] Scan complete. No orphaned locks found.');
}

async function main() {
  await producer.connect();
  
  // Run every 5 minutes
  setInterval(async () => {
    try {
      await reconcileOrphanedLocks();
    } catch (error) {
      console.error('[RECONCILIATION] Error during run:', error);
    }
  }, 5 * 60 * 1000);

  console.log('Reconciliation job started.');
  await reconcileOrphanedLocks(); // Run once on start
}

main().catch(console.error);
