import { Producer } from '../producer/Producer';
import { logger }   from '../utils/logger';

const run = async () => {
  const producer = new Producer({
    clientId:   'cli-producer',
    brokerHost: '127.0.0.1',
    brokerPort: 9092,
    acks:       1,
    batchSize:  10,
    lingerMs:   5,
    retries:    3,
  });

  await producer.connect();

  const topic = process.argv[2] || 'payments';
  const count = parseInt(process.argv[3] || '10');

  logger.info(`Producing ${count} messages to topic: ${topic}`);

  for (let i = 0; i < count; i++) {
    const key   = `user_${Math.floor(Math.random() * 100)}`;
    const value = JSON.stringify({
      transactionId: `TXN_${Date.now()}_${i}`,
      amount:        (Math.random() * 1000).toFixed(2),
      currency:      'INR',
      status:        'INITIATED',
      timestamp:     new Date().toISOString(),
      index:         i,
    });

    const ack = await producer.send(topic, key, value);
    logger.info(`Message ${i + 1}/${count} → partition ${ack.partition}, offset ${ack.offset}`);
  }

  logger.info('Done!', producer.getMetrics());
  await producer.disconnect();
};

run().catch(console.error);
