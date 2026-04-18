import { Consumer } from '../consumer/Consumer';
import { logger }   from '../utils/logger';

const run = async () => {
  const topic   = process.argv[2] || 'payments';
  const groupId = process.argv[3] || 'payment-processors';

  const consumer = new Consumer({
    clientId:       'cli-consumer',
    groupId,
    brokerHost:     '127.0.0.1',
    brokerPort:     9092,
    topics:         [topic],
    maxPollRecords: 10,
    pollIntervalMs: 1000,
    autoCommit:     true,
    autoCommitMs:   5000,
  });

  await consumer.connect();

  logger.info(`Consuming from topic: ${topic}, group: ${groupId}`);
  logger.info('Press Ctrl+C to stop\n');

  let count = 0;

  await consumer.subscribe(async (topic, partition, message) => {
    count++;
    const data = JSON.parse(message.value);
    logger.info(`[${count}] topic=${topic} partition=${partition} offset=${message.offset}`, {
      key:           message.key,
      transactionId: data.transactionId,
      amount:        data.amount,
      status:        data.status,
    });
  });
};

run().catch(console.error);
