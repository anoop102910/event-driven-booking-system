import express from 'express';
import { Kafka } from 'kafkajs';
import { Kysely, PostgresDialect } from 'kysely';
import pkg from 'pg';
const { Pool } = pkg;
import * as dotenv from 'dotenv';
import { KafkaProducer, KafkaConsumer, TOPICS } from '@booking-system/kafka';
import { PgOutbox, OutboxWorker } from '@booking-system/outbox';
import { SagaRepository } from './infrastructure/repositories/saga.repository.js';
import { SagaAggregate } from './domain/aggregates/saga.aggregate.js';

dotenv.config();

const app = express();
const port = process.env.PORT || 3004;

// DB Setup
const db = new Kysely<any>({
  dialect: new PostgresDialect({
    pool: new Pool({
      host: process.env.DB_HOST || 'localhost',
      database: process.env.DB_NAME || 'saga_db',
      user: process.env.DB_USER || 'user',
      password: process.env.DB_PASSWORD || 'password',
      port: Number(process.env.DB_PORT) || 5432,
    }),
  }),
});

// Kafka Setup
const kafka = new Kafka({
  clientId: 'saga-orchestrator',
  brokers: [process.env.KAFKA_BROKER || 'localhost:9092'],
});

const producer = new KafkaProducer(kafka);
const outbox = new PgOutbox(db);
const outboxWorker = new OutboxWorker(outbox, producer);
const repository = new SagaRepository(db);

// Consumer for all relevant events
const eventConsumer = new KafkaConsumer(kafka, producer, {
  groupId: 'saga-orchestrator-group',
  topic: 'all-events', // We will subscribe to multiple topics below
});

async function main() {
  await producer.connect();
  await outboxWorker.start();

  const c = kafka.consumer({ groupId: 'saga-orchestrator-group' });
  await c.connect();
  await c.subscribe({ topics: [TOPICS.BOOKING.EVENTS, TOPICS.INVENTORY.EVENTS, TOPICS.PAYMENT.EVENTS] });

  await c.run({
    eachMessage: async ({ topic, message }) => {
      const event = JSON.parse(message.value?.toString() || '{}');
      console.log(`Saga received event: ${event.type} from ${topic}`);

      // 1. Initial Step: BookingInitiated -> LockSeats
      if (topic === TOPICS.BOOKING.EVENTS && event.type === 'BookingInitiated') {
        const saga = SagaAggregate.start(event.aggregateId, event.payload);
        saga.transition('LOCKING_SEATS');
        await repository.save(saga);
        
        await outbox.insert(TOPICS.INVENTORY.COMMANDS, {
          type: 'LockSeats',
          payload: { bookingId: event.aggregateId, seatIds: event.payload.seatIds }
        }, { sagaId: saga.id });
      }

      // 2. Inventory Result
      if (topic === TOPICS.INVENTORY.EVENTS) {
        // Here we need to find the saga by bookingId. 
        // For this demo, we'll assume we can find it (e.g. by querying an index table we'd normally have)
        if (event.type === 'SeatsLocked') {
           // Transition to PAYMENT_PROCESSING
           await outbox.insert(TOPICS.PAYMENT.COMMANDS, {
             type: 'ProcessPayment',
             payload: { bookingId: event.payload.bookingId, amount: 100 } // amount should come from saga state
           }, {});
        } else if (event.type === 'SeatsLockFailed') {
           // Transition to COMPENSATING -> CancelBooking
           await outbox.insert(TOPICS.BOOKING.COMMANDS, {
             type: 'CancelBooking',
             payload: { bookingId: event.payload.bookingId, reason: 'INVENTORY_UNAVAILABLE' }
           }, {});
        }
      }

      // 3. Payment Result
      if (topic === TOPICS.PAYMENT.EVENTS) {
        if (event.type === 'PaymentProcessed') {
           // Transition to CONFIRMING -> ConfirmBooking
           await outbox.insert(TOPICS.BOOKING.COMMANDS, {
             type: 'ConfirmBooking',
             payload: { bookingId: event.payload.bookingId }
           }, {});
        } else if (event.type === 'PaymentFailed') {
           // Transition to COMPENSATING -> ReleaseSeats + CancelBooking
           await outbox.insert(TOPICS.INVENTORY.COMMANDS, {
             type: 'ReleaseSeats',
             payload: { bookingId: event.payload.bookingId }
           }, {});
           await outbox.insert(TOPICS.BOOKING.COMMANDS, {
             type: 'CancelBooking',
             payload: { bookingId: event.payload.bookingId, reason: 'PAYMENT_FAILED' }
           }, {});
        }
      }
    }
  });

  app.get('/health', (req, res) => res.send('OK'));
  app.listen(port, () => console.log(`Saga orchestrator listening on port ${port}`));
}

main().catch(console.error);
