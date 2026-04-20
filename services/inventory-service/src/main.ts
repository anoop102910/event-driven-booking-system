import express from 'express';
import { Kafka } from 'kafkajs';
import { Kysely, PostgresDialect } from 'kysely';
import pkg from 'pg';
const { Pool } = pkg;
import * as dotenv from 'dotenv';
import { KafkaProducer, KafkaConsumer, TOPICS } from '@booking-system/kafka';
import { PgOutbox, OutboxWorker } from '@booking-system/outbox';
import { PgIdempotency } from '@booking-system/idempotency';
import { LockSeatsHandler } from './commands/lock-seats.handler.js';
import { ReleaseSeatsHandler } from './commands/release-seats.handler.js';

dotenv.config();

const app = express();
const port = process.env.PORT || 3001;

// DB Setup
const db = new Kysely<any>({
  dialect: new PostgresDialect({
    pool: new Pool({
      host: process.env.DB_HOST || 'localhost',
      database: process.env.DB_NAME || 'inventory_db',
      user: process.env.DB_USER || 'user',
      password: process.env.DB_PASSWORD || 'password',
      port: Number(process.env.DB_PORT) || 5432,
    }),
  }),
});

// Kafka Setup
const kafka = new Kafka({
  clientId: 'inventory-service',
  brokers: [process.env.KAFKA_BROKER || 'localhost:9092'],
});

const producer = new KafkaProducer(kafka);
const outbox = new PgOutbox(db);
const outboxWorker = new OutboxWorker(outbox, producer);
const idempotency = new PgIdempotency(db);

const lockSeatsHandler = new LockSeatsHandler(db, outbox, idempotency);
const releaseSeatsHandler = new ReleaseSeatsHandler(db, outbox, idempotency);

const consumer = new KafkaConsumer(kafka, producer, {
  groupId: 'inventory-service-group',
  topic: TOPICS.INVENTORY.COMMANDS,
});

async function main() {
  await producer.connect();
  await outboxWorker.start();

  await consumer.connect();
  await consumer.run(async ({ message }) => {
    const payload = JSON.parse(message.value?.toString() || '{}');
    const type = payload.type;
    const body = payload.payload;
    const idempotencyKey = message.key?.toString() || body.bookingId; // Fallback

    console.log(`Processing command: ${type}`, body);

    if (type === 'LockSeats') {
      await lockSeatsHandler.handle(body, idempotencyKey);
    } else if (type === 'ReleaseSeats') {
      await releaseSeatsHandler.handle(body, idempotencyKey);
    }
  });

  app.get('/health', (req, res) => res.send('OK'));
  app.listen(port, () => console.log(`Inventory service listening on port ${port}`));
}

main().catch(console.error);
