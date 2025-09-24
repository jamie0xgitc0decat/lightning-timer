import { TimerManager } from '../src';

async function stressTest() {
  const manager = new TimerManager({
    tickRate: 1,
    maxConcurrentCallbacks: 1000,
    enableLogging: false
  });

  const numTimers = 10000;
  const results = {
    executed: 0,
    errors: 0
  };

  console.log(`Creating ${numTimers} timers...`);
  const startTime = Date.now();

  for (let i = 0; i < numTimers; i++) {
    const delay = Math.random() * 1000;

    manager.scheduleFunction(delay, () => {
      results.executed++;
      if (results.executed % 1000 === 0) {
        console.log(`Executed ${results.executed} timers`);
      }
    });
  }

  console.log(`All timers scheduled in ${Date.now() - startTime}ms`);
  console.log('Initial stats:', manager.getStats());

  manager.start();

  const statsInterval = setInterval(() => {
    const stats = manager.getStats();
    console.log(`Queue: ${stats.queueSize}, Active: ${stats.activeCallbacks}, Processed: ${stats.processedCount}`);
  }, 100);

  setTimeout(() => {
    clearInterval(statsInterval);
    const finalStats = manager.getStats();
    console.log('\n=== Final Results ===');
    console.log('Final stats:', finalStats);
    console.log(`Executed: ${results.executed}/${numTimers}`);
    console.log(`Errors: ${results.errors}`);
    console.log(`Total time: ${Date.now() - startTime}ms`);

    manager.stop();
    process.exit(0);
  }, 2000);
}

stressTest().catch(console.error);