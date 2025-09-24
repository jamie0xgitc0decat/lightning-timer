import { LightningTimer } from '../src';

async function basicExample() {
  const timer = new LightningTimer({
    tickRate: 1,
    maxConcurrentCallbacks: 100,
    enableLogging: true
  });

  // Schedule using UTC timestamp
  const now = Date.now();
  timer.scheduleFunctionAt(now + 100, () => {
    console.log('Timer 1: Executed at specific timestamp');
  });

  // Schedule using nanosecond precision
  const nanoTime = BigInt(now) * 1000000n + 50000000n; // 50ms in nanoseconds
  timer.scheduleFunctionAt(nanoTime, () => {
    console.log('Timer 2: Executed with nanosecond precision');
  });

  // Use convenience method with delay
  timer.scheduleFunction(200, async () => {
    console.log('Timer 3: Async function executed after 200ms delay');
    await new Promise(resolve => setTimeout(resolve, 10));
    console.log('Timer 3: Async function completed');
  });

  // Schedule at future timestamp
  const futureTime = new Date(Date.now() + 150).getTime();
  timer.scheduleFunctionAt(futureTime, () => {
    console.log('Timer 4: Executed at future timestamp');
    console.log('Current stats:', timer.getStats());
  });

  timer.start();

  setTimeout(() => {
    console.log('Final stats:', timer.getStats());
    timer.stop();
    process.exit(0);
  }, 500);
}

basicExample().catch(console.error);