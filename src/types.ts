export type CallbackType = 'webhook' | 'kafka' | 'function';

export interface WebhookConfig {
  url: string;
  method?: 'GET' | 'POST' | 'PUT' | 'PATCH' | 'DELETE';
  headers?: Record<string, string>;
  body?: any;
}

export interface KafkaConfig {
  topic: string;
  message: any;
  key?: string;
  partition?: number;
  headers?: Record<string, string>;
}

export type CallbackFunction = () => void | Promise<void>;

export interface TimerCallback {
  type: CallbackType;
  webhook?: WebhookConfig;
  kafka?: KafkaConfig;
  function?: CallbackFunction;
}

export interface TimerEvent {
  id: string;
  scheduledAt: bigint;
  callback: TimerCallback;
  retryCount?: number;
  maxRetries?: number;
  metadata?: any;
}