import { Kafka, Producer, Message } from 'kafkajs';

export class KafkaProducer {
  private producer: Producer;

  constructor(kafka: Kafka) {
    this.producer = kafka.producer();
  }

  async connect(): Promise<void> {
    await this.producer.connect();
  }

  async disconnect(): Promise<void> {
    await this.producer.disconnect();
  }

  async publish(topic: string, messages: Message | Message[]): Promise<void> {
    const messagesArray = Array.isArray(messages) ? messages : [messages];
    await this.producer.send({
      topic,
      messages: messagesArray,
    });
  }
}
