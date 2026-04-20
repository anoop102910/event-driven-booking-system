export interface PaymentGatewayResponse {
  success: boolean;
  transactionId?: string;
  error?: string;
}

export class MockPaymentGateway {
  constructor(private failureChance: number = 0.1) {} // 10% default

  async charge(amount: number, idempotencyKey: string): Promise<PaymentGatewayResponse> {
    console.log(`Charging ${amount} with key ${idempotencyKey}`);
    
    // Simulate network delay
    await new Promise((resolve) => setTimeout(resolve, 500));

    // Simulated failure
    if (Math.random() < this.failureChance) {
      return {
        success: false,
        error: 'GATEWAY_REJECTED',
      };
    }

    return {
      success: true,
      transactionId: `mock_tx_${Math.random().toString(36).substring(7)}`,
    };
  }

  async refund(transactionId: string): Promise<PaymentGatewayResponse> {
    console.log(`Refunding transaction ${transactionId}`);
    await new Promise((resolve) => setTimeout(resolve, 500));
    return { success: true };
  }
}
