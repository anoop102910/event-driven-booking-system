import { Kafka, Consumer, EachMessageHandler, EachMessagePayload } from 'kafkajs';
import { RetryableError, NonRetryableError } from '@booking-system/common';
import { getRetryTopic, getDlqTopic } from './topic-registry.js';
import { KafkaProducer } from './producer.js';

export interface ConsumerConfig {
  groupId: string;
  topic: string;
}

export class KafkaConsumer {
  private consumer: Consumer;

  constructor(
    private kafka: Kafka,
    private producer: KafkaProducer,
    private config: ConsumerConfig
  ) {
    this.consumer = kafka.consumer({ groupId: config.groupId });
  }

  async connect(): Promise<void> {
    await this.consumer.connect();
    await this.consumer.subscribe({ topic: this.config.topic, fromBeginning: false });
  }

  async disconnect(): Promise<void> {
    await this.consumer.disconnect();
  }

  async run(handler: (payload: EachMessagePayload) => Promise<void>): Promise<void> {
    await this.consumer.eachMessage(async (payload) => {
      try {
        await handler(payload);
      } catch (error) {
        console.error(`Error processing message from topic ${payload.topic}:`, error);
        
        if (error instanceof RetryableError) {
          await this.routeToRetry(payload);
        } else {
          await this.routeToDlq(payload);
        }
      }
    });
  }

  private async routeToRetry(payload: EachMessagePayload): Promise<void> {
    const retryTopic = getRetryTopic(payload.topic);
    console.log(`Routing message to retry topic: ${retryTopic}`);
    // Simple implementation: publish to retry topic. 
    // A separate retry consumer would eventually repoll these with backoff.
    await this.producer.publish(retryTopic, {
      key: payload.message.key,
      value: payload.message.value,
      headers: payload.message.headers,
    });
  }

  private async routeToDlq(payload: EachMessagePayload): Promise<void> {
    const dlqTopic = getDlqTopic(payload.topic);
    console.log(`Routing message to DLQ topic: ${dlqTopic}`);
    await this.producer.publish(dlqTopic, {
      key: payload.message.key,
      value: payload.message.value,
      headers: payload.message.headers,
    });
  }
}
