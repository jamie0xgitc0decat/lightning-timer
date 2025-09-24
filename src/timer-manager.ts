import { PriorityQueue } from './priority-queue';
import { TimerEvent, TimerCallback, WebhookConfig, KafkaConfig } from './types';
import { TimeUtils } from './time-utils';
import { CallbackExecutor } from './callback-executor';

export interface LightningTimerConfig {
  tickRate?: number;
  maxConcurrentCallbacks?: number;
  enableLogging?: boolean;
}

export class LightningTimer {
  private queue: PriorityQueue<TimerEvent>;
  private running: boolean = false;
  private tickRate: number;
  private maxConcurrentCallbacks: number;
  private enableLogging: boolean;
  private activeCallbacks: number = 0;
  private processedCount: number = 0;
  private errorCount: number = 0;
  private intervalId?: NodeJS.Timeout;
  private executor: CallbackExecutor;
  private idCounter: number = 0;

  constructor(config: LightningTimerConfig = {}) {
    this.tickRate = config.tickRate || 1;
    this.maxConcurrentCallbacks = config.maxConcurrentCallbacks || 100;
    this.enableLogging = config.enableLogging || false;

    this.queue = new PriorityQueue<TimerEvent>((a, b) => {
      if (a.scheduledAt < b.scheduledAt) return -1;
      if (a.scheduledAt > b.scheduledAt) return 1;
      return 0;
    });

    this.executor = new CallbackExecutor();
  }

  private generateId(): string {
    return `timer_${Date.now()}_${this.idCounter++}`;
  }

  scheduleAt(timestampMs: number | bigint, callback: TimerCallback, metadata?: any): string {
    const id = this.generateId();
    let scheduledAt: bigint;

    if (typeof timestampMs === 'bigint') {
      // Input is nanosecond timestamp
      scheduledAt = timestampMs;
    } else {
      // Input is millisecond timestamp
      scheduledAt = TimeUtils.millisToNano(timestampMs);
    }

    const event: TimerEvent = {
      id,
      scheduledAt,
      callback,
      metadata,
      retryCount: 0,
      maxRetries: 3
    };

    this.queue.enqueue(event);

    if (this.enableLogging) {
      const nowNano = TimeUtils.getCurrentTimeNano();
      const delayMs = TimeUtils.nanoToMillis(scheduledAt - nowNano);
      console.log(`Timer ${id} scheduled for ${new Date(Number(scheduledAt / 1000000n)).toISOString()} (${delayMs}ms from now)`);
    }

    return id;
  }

  scheduleWebhookAt(timestampMs: number | bigint, config: WebhookConfig, metadata?: any): string {
    return this.scheduleAt(timestampMs, { type: 'webhook', webhook: config }, metadata);
  }

  scheduleKafkaAt(timestampMs: number | bigint, config: KafkaConfig, metadata?: any): string {
    return this.scheduleAt(timestampMs, { type: 'kafka', kafka: config }, metadata);
  }

  scheduleFunctionAt(timestampMs: number | bigint, fn: () => void | Promise<void>, metadata?: any): string {
    return this.scheduleAt(timestampMs, { type: 'function', function: fn }, metadata);
  }

  // Convenience methods with delay in ms
  schedule(delayMs: number, callback: TimerCallback, metadata?: any): string {
    const timestampMs = Date.now() + delayMs;
    return this.scheduleAt(timestampMs, callback, metadata);
  }

  scheduleWebhook(delayMs: number, config: WebhookConfig, metadata?: any): string {
    const timestampMs = Date.now() + delayMs;
    return this.scheduleWebhookAt(timestampMs, config, metadata);
  }

  scheduleKafka(delayMs: number, config: KafkaConfig, metadata?: any): string {
    const timestampMs = Date.now() + delayMs;
    return this.scheduleKafkaAt(timestampMs, config, metadata);
  }

  scheduleFunction(delayMs: number, fn: () => void | Promise<void>, metadata?: any): string {
    const timestampMs = Date.now() + delayMs;
    return this.scheduleFunctionAt(timestampMs, fn, metadata);
  }

  private async processTimers(): Promise<void> {
    const currentTime = TimeUtils.getCurrentTimeNano();
    const batch: TimerEvent[] = [];

    while (!this.queue.isEmpty()) {
      const nextTimer = this.queue.peek();
      if (!nextTimer || nextTimer.scheduledAt > currentTime) {
        break;
      }

      const timer = this.queue.dequeue();
      if (timer) {
        batch.push(timer);
      }

      if (batch.length >= this.maxConcurrentCallbacks) {
        break;
      }
    }

    for (const timer of batch) {
      if (this.activeCallbacks >= this.maxConcurrentCallbacks) {
        this.queue.enqueue(timer);
        break;
      }

      this.activeCallbacks++;
      this.executeCallback(timer).finally(() => {
        this.activeCallbacks--;
      });
    }
  }

  private async executeCallback(event: TimerEvent): Promise<void> {
    try {
      if (this.enableLogging) {
        const delayNano = TimeUtils.diffNano(TimeUtils.getCurrentTimeNano(), event.scheduledAt);
        console.log(`Executing timer ${event.id}, delay: ${TimeUtils.nanoToMillis(delayNano)}ms`);
      }

      await this.executor.execute(event.callback);
      this.processedCount++;
    } catch (error) {
      this.errorCount++;

      if (this.enableLogging) {
        console.error(`Error executing timer ${event.id}:`, error);
      }

      if (event.retryCount !== undefined &&
          event.maxRetries !== undefined &&
          event.retryCount < event.maxRetries) {
        event.retryCount++;
        event.scheduledAt = TimeUtils.addMillisToNano(TimeUtils.getCurrentTimeNano(), 1000);
        this.queue.enqueue(event);

        if (this.enableLogging) {
          console.log(`Retrying timer ${event.id} (attempt ${event.retryCount}/${event.maxRetries})`);
        }
      }
    }
  }

  start(): void {
    if (this.running) {
      throw new Error('LightningTimer is already running');
    }

    this.running = true;

    const gameLoop = () => {
      if (!this.running) return;

      this.processTimers().catch(error => {
        if (this.enableLogging) {
          console.error('Error in game loop:', error);
        }
      });
    };

    this.intervalId = setInterval(gameLoop, this.tickRate);

    if (this.enableLogging) {
      console.log(`LightningTimer started with tick rate: ${this.tickRate}ms`);
    }
  }

  stop(): void {
    this.running = false;

    if (this.intervalId) {
      clearInterval(this.intervalId);
      this.intervalId = undefined;
    }

    if (this.enableLogging) {
      console.log('LightningTimer stopped');
    }
  }

  getStats() {
    return {
      queueSize: this.queue.size(),
      activeCallbacks: this.activeCallbacks,
      processedCount: this.processedCount,
      errorCount: this.errorCount,
      isRunning: this.running
    };
  }

  clear(): void {
    while (!this.queue.isEmpty()) {
      this.queue.dequeue();
    }
    this.processedCount = 0;
    this.errorCount = 0;
  }
}