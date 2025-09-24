import { PriorityQueue } from './priority-queue';
import { TimerEvent, TimerCallback, WebhookConfig, KafkaConfig } from './types';
import { TimeUtils } from './time-utils';
import { CallbackExecutor } from './callback-executor';

export interface TimerManagerConfig {
  tickRate?: number;
  maxConcurrentCallbacks?: number;
  enableLogging?: boolean;
}

export class TimerManager {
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

  constructor(config: TimerManagerConfig = {}) {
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

  scheduleTimer(delayMs: number, callback: TimerCallback, metadata?: any): string {
    const id = this.generateId();
    const scheduledAt = TimeUtils.addMillisToNano(TimeUtils.getCurrentTimeNano(), delayMs);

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
      console.log(`Timer ${id} scheduled for ${delayMs}ms from now`);
    }

    return id;
  }

  scheduleWebhook(delayMs: number, config: WebhookConfig, metadata?: any): string {
    return this.scheduleTimer(delayMs, { type: 'webhook', webhook: config }, metadata);
  }

  scheduleKafkaMessage(delayMs: number, config: KafkaConfig, metadata?: any): string {
    return this.scheduleTimer(delayMs, { type: 'kafka', kafka: config }, metadata);
  }

  scheduleFunction(delayMs: number, fn: () => void | Promise<void>, metadata?: any): string {
    return this.scheduleTimer(delayMs, { type: 'function', function: fn }, metadata);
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
      throw new Error('TimerManager is already running');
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
      console.log(`TimerManager started with tick rate: ${this.tickRate}ms`);
    }
  }

  stop(): void {
    this.running = false;

    if (this.intervalId) {
      clearInterval(this.intervalId);
      this.intervalId = undefined;
    }

    if (this.enableLogging) {
      console.log('TimerManager stopped');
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