import { TimerManager } from '../src';

async function webhookExample() {
  const manager = new TimerManager({
    tickRate: 1,
    enableLogging: true
  });

  manager.scheduleWebhook(1000, {
    url: 'https://jsonplaceholder.typicode.com/posts',
    method: 'POST',
    headers: {
      'Content-Type': 'application/json'
    },
    body: {
      title: 'Timer triggered webhook',
      body: 'This webhook was triggered by the timer library',
      userId: 1,
      timestamp: new Date().toISOString()
    }
  }, { customId: 'webhook-1' });

  manager.scheduleWebhook(2000, {
    url: 'https://jsonplaceholder.typicode.com/posts/1',
    method: 'GET'
  }, { customId: 'webhook-2' });

  const timerId = manager.scheduleTimer(500, {
    type: 'webhook',
    webhook: {
      url: 'https://httpbin.org/delay/1',
      method: 'GET'
    }
  });

  console.log(`Scheduled timer with ID: ${timerId}`);

  manager.start();

  setTimeout(() => {
    console.log('Final stats:', manager.getStats());
    manager.stop();
    process.exit(0);
  }, 5000);
}

webhookExample().catch(console.error);