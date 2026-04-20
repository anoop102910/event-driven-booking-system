import express from 'express';
import { Kafka } from 'kafkajs';
import { Kysely, PostgresDialect } from 'kysely';
import pkg from 'pg';
const { Pool } = pkg;
import * as dotenv from 'dotenv';
import { KafkaProducer, KafkaConsumer, TOPICS } from '@booking-system/kafka';
import { PgOutbox, OutboxWorker } from '@booking-system/outbox';
import { PgIdempotency } from '@booking-system/idempotency';
import { BookingRepository } from './infrastructure/repositories/booking.repository.js';
import { BookingAggregate } from './domain/aggregates/booking.aggregate.js';
import { BookingProjector } from './infrastructure/projections/booking.projector.js';

dotenv.config();

const app = express();
app.use(express.json());
const port = process.env.PORT || 3002;

// DB Setup
const db = new Kysely<any>({
  dialect: new PostgresDialect({
    pool: new Pool({
      host: process.env.DB_HOST || 'localhost',
      database: process.env.DB_NAME || 'booking_db',
      user: process.env.DB_USER || 'user',
      password: process.env.DB_PASSWORD || 'password',
      port: Number(process.env.DB_PORT) || 5432,
    }),
  }),
});

// Kafka Setup
const kafka = new Kafka({
  clientId: 'booking-service',
  brokers: [process.env.KAFKA_BROKER || 'localhost:9092'],
});

const producer = new KafkaProducer(kafka);
const outbox = new PgOutbox(db);
const outboxWorker = new OutboxWorker(outbox, producer);
const idempotency = new PgIdempotency(db);
const repository = new BookingRepository(db);
const projector = new BookingProjector(db);

// Consumers
const commandConsumer = new KafkaConsumer(kafka, producer, {
  groupId: 'booking-service-commands',
  topic: TOPICS.BOOKING.COMMANDS,
});

const eventConsumer = new KafkaConsumer(kafka, producer, {
  groupId: 'booking-service-event-projector',
  topic: TOPICS.BOOKING.EVENTS,
});

async function main() {
  await producer.connect();
  await outboxWorker.start();

  await commandConsumer.connect();
  await commandConsumer.run(async ({ message }) => {
    const payload = JSON.parse(message.value?.toString() || '{}');
    const type = payload.type;
    const body = payload.payload;
    const idempotencyKey = message.key?.toString() || body.bookingId;

    console.log(`Processing command: ${type}`, body);

    if (type === 'CreateBooking') {
      const isAcquired = await idempotency.tryAcquire(idempotencyKey, 'booking.create');
      if (isAcquired) {
        try {
          const aggregate = BookingAggregate.create(body.userId, body.seatIds, body.totalPrice);
          await repository.save(aggregate);
          await idempotency.complete(idempotencyKey, 'booking.create', { bookingId: aggregate.id });
        } catch (error) {
          await idempotency.fail(idempotencyKey, 'booking.create');
          throw error;
        }
      }
    } else if (type === 'ConfirmBooking') {
      const aggregate = await repository.getById(body.bookingId);
      if (aggregate) {
        aggregate.confirm();
        await repository.save(aggregate);
      }
    } else if (type === 'CancelBooking') {
      const aggregate = await repository.getById(body.bookingId);
      if (aggregate) {
        aggregate.cancel(body.reason || 'System cancelled');
        await repository.save(aggregate);
      }
    }
  });

  await eventConsumer.connect();
  await eventConsumer.run(async ({ message }) => {
    const event = JSON.parse(message.value?.toString() || '{}');
    console.log(`Projecting event: ${event.type}`, event.aggregateId);
    await projector.handle(event);
  });

  // Read API
  app.get('/bookings/:id', async (req, res) => {
    const booking = await db
      .selectFrom('booking_projections')
      .selectAll()
      .where('id', '=', req.params.id)
      .executeTakeFirst();
    if (!booking) return res.status(404).send('Not found');
    res.json(booking);
  });

  app.get('/health', (req, res) => res.send('OK'));
  app.listen(port, () => console.log(`Booking service listening on port ${port}`));
}

main().catch(console.error);
