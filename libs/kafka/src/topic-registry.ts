export const TOPICS = {
  BOOKING: {
    COMMANDS: 'booking.commands',
    EVENTS: 'booking.events',
    RETRY: 'booking.commands.retry',
    DLQ: 'booking.commands.dlq',
  },
  INVENTORY: {
    COMMANDS: 'inventory.commands',
    EVENTS: 'inventory.events',
    RETRY: 'inventory.commands.retry',
    DLQ: 'inventory.commands.dlq',
  },
  PAYMENT: {
    COMMANDS: 'payment.commands',
    EVENTS: 'payment.events',
    RETRY: 'payment.commands.retry',
    DLQ: 'payment.commands.dlq',
  },
  NOTIFICATION: {
    EVENTS: 'notification.events',
  },
};

export function getRetryTopic(topic: string): string {
  return `${topic}.retry`;
}

export function getDlqTopic(topic: string): string {
  return `${topic}.dlq`;
}
