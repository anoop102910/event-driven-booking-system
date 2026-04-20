import express from 'express';
import { Kafka } from 'kafkajs';
import { Kysely, PostgresDialect } from 'kysely';
import pkg from 'pg';
const { Pool } = pkg;
import * as dotenv from 'dotenv';
import { KafkaProducer, KafkaConsumer, TOPICS } from '@booking-system/kafka';
import { PgOutbox, OutboxWorker } from '@booking-system/outbox';
import { PgIdempotency } from '@booking-system/idempotency';
import { PaymentRepository } from './infrastructure/repositories/payment.repository.js';
import { PaymentAggregate } from './domain/aggregates/payment.aggregate.js';
import { MockPaymentGateway } from './infrastructure/gateways/payment-gateway.mock.js';

dotenv.config();

const app = express();
const port = process.env.PORT || 3003;

// DB Setup
const db = new Kysely<any>({
  dialect: new PostgresDialect({
    pool: new Pool({
      host: process.env.DB_HOST || 'localhost',
      database: process.env.DB_NAME || 'payment_db',
      user: process.env.DB_USER || 'user',
      password: process.env.DB_PASSWORD || 'password',
      port: Number(process.env.DB_PORT) || 5432,
    }),
  }),
});

// Kafka Setup
const kafka = new Kafka({
  clientId: 'payment-service',
  brokers: [process.env.KAFKA_BROKER || 'localhost:9092'],
});

const producer = new KafkaProducer(kafka);
const outbox = new PgOutbox(db);
const outboxWorker = new OutboxWorker(outbox, producer);
const idempotency = new PgIdempotency(db);
const repository = new PaymentRepository(db);
const gateway = new MockPaymentGateway(0.1); // 10% failure chance

const consumer = new KafkaConsumer(kafka, producer, {
  groupId: 'payment-service-group',
  topic: TOPICS.PAYMENT.COMMANDS,
});

async function main() {
  await producer.connect();
  await outboxWorker.start();

  await consumer.connect();
  await consumer.run(async ({ message }) => {
    const payload = JSON.parse(message.value?.toString() || '{}');
    const type = payload.type;
    const body = payload.payload;
    const idempotencyKey = message.key?.toString() || body.bookingId;

    console.log(`Processing command: ${type}`, body);

    if (type === 'ProcessPayment') {
      const isAcquired = await idempotency.tryAcquire(idempotencyKey, 'payment.process');
      if (isAcquired) {
        try {
          const aggregate = PaymentAggregate.initiate(body.bookingId, body.amount);
          
          const result = await gateway.charge(body.amount, idempotencyKey);
          
          if (result.success) {
            aggregate.process();
          } else {
            aggregate.fail(result.error || 'GATEWAY_FAILURE');
          }
          
          await repository.save(aggregate);
          await idempotency.complete(idempotencyKey, 'payment.process');
        } catch (error) {
          await idempotency.fail(idempotencyKey, 'payment.process');
          throw error;
        }
      }
    } else if (type === 'RefundPayment') {
      // Logic to find payment by bookingId or use provided paymentId
      // For Saga, we usually pass paymentId or use the same idempotencyKey tracking
      console.log('RefundPayment command received', body);
      // Implementation depends on how we track paymentId in Saga
    }
  });

  app.get('/health', (req, res) => res.send('OK'));
  app.listen(port, () => console.log(`Payment service listening on port ${port}`));
}

main().catch(console.error);
