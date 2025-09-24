import { LightningTimer } from '../src';

async function stressTest() {
  const timer = new LightningTimer({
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
    // Schedule at specific timestamps spread over next 1 second
    const executeAt = startTime + Math.random() * 1000;

    timer.scheduleFunctionAt(executeAt, () => {
      results.executed++;
      if (results.executed % 1000 === 0) {
        console.log(`Executed ${results.executed} timers`);
      }
    });
  }

  console.log(`All timers scheduled in ${Date.now() - startTime}ms`);
  console.log('Initial stats:', timer.getStats());

  timer.start();

  const statsInterval = setInterval(() => {
    const stats = timer.getStats();
    console.log(`Queue: ${stats.queueSize}, Active: ${stats.activeCallbacks}, Processed: ${stats.processedCount}`);
  }, 100);

  setTimeout(() => {
    clearInterval(statsInterval);
    const finalStats = timer.getStats();
    console.log('\n=== Final Results ===');
    console.log('Final stats:', finalStats);
    console.log(`Executed: ${results.executed}/${numTimers}`);
    console.log(`Errors: ${results.errors}`);
    console.log(`Total time: ${Date.now() - startTime}ms`);

    timer.stop();
    process.exit(0);
  }, 2000);
}

stressTest().catch(console.error);