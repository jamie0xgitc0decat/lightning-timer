import { TimerManager } from '../src';

async function basicExample() {
  const manager = new TimerManager({
    tickRate: 1,
    maxConcurrentCallbacks: 100,
    enableLogging: true
  });

  manager.scheduleFunction(100, () => {
    console.log('Timer 1: Executed after 100ms');
  });

  manager.scheduleFunction(50, () => {
    console.log('Timer 2: Executed after 50ms');
  });

  manager.scheduleFunction(200, async () => {
    console.log('Timer 3: Async function executed after 200ms');
    await new Promise(resolve => setTimeout(resolve, 10));
    console.log('Timer 3: Async function completed');
  });

  manager.scheduleFunction(150, () => {
    console.log('Timer 4: Executed after 150ms');
    console.log('Current stats:', manager.getStats());
  });

  manager.start();

  setTimeout(() => {
    console.log('Final stats:', manager.getStats());
    manager.stop();
    process.exit(0);
  }, 500);
}

basicExample().catch(console.error);