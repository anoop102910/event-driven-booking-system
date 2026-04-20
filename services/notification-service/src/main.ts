import express from 'express';
import { Kafka } from 'kafkajs';
import * as dotenv from 'dotenv';
import { KafkaProducer, KafkaConsumer, TOPICS } from '@booking-system/kafka';

dotenv.config();

const app = express();
const port = process.env.PORT || 3005;

const kafka = new Kafka({
  clientId: 'notification-service',
  brokers: [process.env.KAFKA_BROKER || 'localhost:9092'],
});

const producer = new KafkaProducer(kafka);
const consumer = new KafkaConsumer(kafka, producer, {
  groupId: 'notification-service-group',
  topic: TOPICS.BOOKING.EVENTS,
});

async function main() {
  await producer.connect();
  await consumer.connect();
  await consumer.run(async ({ message }) => {
    const event = JSON.parse(message.value?.toString() || '{}');
    console.log(`Notification service received event: ${event.type}`, event.aggregateId);

    if (event.type === 'BookingConfirmed') {
      console.log(`[NOTIFICATION] Booking ${event.aggregateId} is CONFIRMED. Sending email to user...`);
    } else if (event.type === 'BookingCancelled') {
      console.log(`[NOTIFICATION] Booking ${event.aggregateId} is CANCELLED. Reason: ${event.payload.reason || 'N/A'}`);
    }
  });

  app.get('/health', (req, res) => res.send('OK'));
  app.listen(port, () => console.log(`Notification service listening on port ${port}`));
}

main().catch(console.error);
