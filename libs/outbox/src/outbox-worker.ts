import { IOutbox } from './outbox.interface.js';
import { KafkaProducer } from '@booking-system/kafka';

export class OutboxWorker {
  private isRunning = false;

  constructor(
    private outbox: IOutbox,
    private producer: KafkaProducer,
    private options = { batchSize: 10, pollIntervalMs: 5000 }
  ) {}

  async start(): Promise<void> {
    if (this.isRunning) return;
    this.isRunning = true;
    console.log('Outbox worker started');
    this.poll();
  }

  async stop(): Promise<void> {
    this.isRunning = false;
    console.log('Outbox worker stopped');
  }

  private async poll(): Promise<void> {
    while (this.isRunning) {
      try {
        const messages = await this.outbox.getPending(this.options.batchSize);
        if (messages.length === 0) {
          await new Promise((resolve) => setTimeout(resolve, this.options.pollIntervalMs));
          continue;
        }

        for (const message of messages) {
          try {
            await this.producer.publish(message.topic, {
              key: message.id,
              value: JSON.stringify(message.payload),
              headers: {
                metadata: JSON.stringify(message.metadata),
              },
            });
            await this.outbox.markAsPublished(message.id);
          } catch (error: any) {
            console.error(`Failed to publish outbox message ${message.id}:`, error);
            await this.outbox.markAsFailed(message.id, error.message);
          }
        }
      } catch (error) {
        console.error('Error in outbox worker poll loop:', error);
        await new Promise((resolve) => setTimeout(resolve, this.options.pollIntervalMs));
      }
    }
  }
}
