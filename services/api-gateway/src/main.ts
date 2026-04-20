import express from 'express';
import { Kafka } from 'kafkajs';
import * as dotenv from 'dotenv';
import { v4 as uuidv4 } from 'uuid';
import { KafkaProducer, TOPICS } from '@booking-system/kafka';

dotenv.config();

const app = express();
app.use(express.json());
const port = process.env.PORT || 3000;

const kafka = new Kafka({
  clientId: 'api-gateway',
  brokers: [process.env.KAFKA_BROKER || 'localhost:9092'],
});

const producer = new KafkaProducer(kafka);

app.post('/bookings', async (req, res) => {
  const { userId, seatIds, totalPrice } = req.body;
  const idempotencyKey = req.headers['x-idempotency-key'] as string || uuidv4();
  const bookingId = uuidv4();

  try {
    await producer.publish(TOPICS.BOOKING.COMMANDS, {
      key: idempotencyKey,
      value: JSON.stringify({
        type: 'CreateBooking',
        payload: { userId, seatIds, totalPrice, bookingId }
      }),
    });

    res.status(202).json({
      message: 'Booking request accepted',
      bookingId,
      idempotencyKey
    });
  } catch (error) {
    console.error('Failed to publish CreateBooking command:', error);
    res.status(500).json({ error: 'Internal Server Error' });
  }
});

// Proxy for read model (Booking Service)
app.get('/bookings/:id', async (req, res) => {
  // In a real system, this could be a proxy to the booking service projection API
  res.status(501).send('Proxy to Booking Read Model not implemented in this gateway demo');
});

async function main() {
  await producer.connect();
  app.listen(port, () => console.log(`API Gateway listening on port ${port}`));
}

main().catch(console.error);
