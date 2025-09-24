import axios, { AxiosRequestConfig } from 'axios';
import { Kafka, Producer, ProducerRecord } from 'kafkajs';
import { TimerCallback } from './types';

export interface KafkaConnectionConfig {
  clientId: string;
  brokers: string[];
  ssl?: boolean;
  sasl?: {
    mechanism: string;
    username: string;
    password: string;
  };
}

export class CallbackExecutor {
  private kafkaProducer?: Producer;
  private kafkaConfig?: KafkaConnectionConfig;

  async configureKafka(config: KafkaConnectionConfig): Promise<void> {
    this.kafkaConfig = config;

    const kafka = new Kafka({
      clientId: config.clientId,
      brokers: config.brokers,
      ssl: config.ssl,
      sasl: config.sasl as any
    });

    this.kafkaProducer = kafka.producer();
    await this.kafkaProducer.connect();
  }

  async disconnectKafka(): Promise<void> {
    if (this.kafkaProducer) {
      await this.kafkaProducer.disconnect();
      this.kafkaProducer = undefined;
    }
  }

  async execute(callback: TimerCallback): Promise<void> {
    switch (callback.type) {
      case 'webhook':
        await this.executeWebhook(callback);
        break;
      case 'kafka':
        await this.executeKafka(callback);
        break;
      case 'function':
        await this.executeFunction(callback);
        break;
      default:
        throw new Error(`Unknown callback type: ${(callback as any).type}`);
    }
  }

  private async executeWebhook(callback: TimerCallback): Promise<void> {
    if (!callback.webhook) {
      throw new Error('Webhook configuration is missing');
    }

    const config = callback.webhook;
    const axiosConfig: AxiosRequestConfig = {
      url: config.url,
      method: config.method || 'POST',
      headers: config.headers || {},
      data: config.body,
      timeout: 30000,
      validateStatus: (status) => status < 500
    };

    try {
      const response = await axios(axiosConfig);

      if (response.status >= 400) {
        throw new Error(`Webhook returned error status: ${response.status}`);
      }
    } catch (error) {
      if (axios.isAxiosError(error)) {
        throw new Error(`Webhook request failed: ${error.message}`);
      }
      throw error;
    }
  }

  private async executeKafka(callback: TimerCallback): Promise<void> {
    if (!callback.kafka) {
      throw new Error('Kafka configuration is missing');
    }

    if (!this.kafkaProducer) {
      throw new Error('Kafka producer is not configured. Call configureKafka() first.');
    }

    const config = callback.kafka;
    const record: ProducerRecord = {
      topic: config.topic,
      messages: [{
        key: config.key,
        value: typeof config.message === 'string'
          ? config.message
          : JSON.stringify(config.message),
        partition: config.partition,
        headers: config.headers
      }]
    };

    await this.kafkaProducer.send(record);
  }

  private async executeFunction(callback: TimerCallback): Promise<void> {
    if (!callback.function) {
      throw new Error('Function callback is missing');
    }

    await callback.function();
  }
}