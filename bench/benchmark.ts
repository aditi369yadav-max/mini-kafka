// ============================================================
// Benchmark — Measures Throughput
//
// This is what you show in interviews:
// "I benchmarked my implementation at X messages/second"
//
// Run: npm run bench
// ============================================================

import { Producer } from '../src/producer/Producer';
import { Consumer } from '../src/consumer/Consumer';
import { logger }   from '../src/utils/logger';

const MESSAGES     = 10_000;
const BATCH_SIZE   = 100;
const LINGER_MS    = 1;
const TOPIC        = 'bench-topic';

const bench = async () => {
  console.log('\n════════════════════════════════════════════');
  console.log('        MINI KAFKA — BENCHMARK              ');
  console.log('════════════════════════════════════════════');
  console.log(`Messages:    ${MESSAGES.toLocaleString()}`);
  console.log(`Batch size:  ${BATCH_SIZE}`);
  console.log(`Topic:       ${TOPIC}`);
  console.log('════════════════════════════════════════════\n');

  // ── Producer Benchmark ────────────────────────────────────
  const producer = new Producer({
    clientId:   'bench-producer',
    brokerHost: '127.0.0.1',
    brokerPort: 9092,
    acks:       1,
    batchSize:  BATCH_SIZE,
    lingerMs:   LINGER_MS,
    retries:    3,
  });

  await producer.connect();

  const payload = JSON.stringify({
    transactionId: 'TXN_BENCH',
    amount:        '500.00',
    currency:      'INR',
    data:          'x'.repeat(100), // 100 byte payload
  });

  console.log('📤 Starting producer benchmark...');
  const produceStart = Date.now();

  const promises = [];
  for (let i = 0; i < MESSAGES; i++) {
    promises.push(producer.send(TOPIC, `key_${i % 100}`, payload));
  }

  await Promise.all(promises);
  const produceTime = Date.now() - produceStart;
  const produceThroughput = Math.round(MESSAGES / (produceTime / 1000));

  console.log(`\n✅ Producer Results:`);
  console.log(`   Messages:    ${MESSAGES.toLocaleString()}`);
  console.log(`   Time:        ${produceTime}ms`);
  console.log(`   Throughput:  ${produceThroughput.toLocaleString()} msg/sec`);
  console.log(`   Latency:     ${(produceTime / MESSAGES).toFixed(2)}ms avg`);

  await producer.disconnect();

  // ── Consumer Benchmark ────────────────────────────────────
  const consumer = new Consumer({
    clientId:       'bench-consumer',
    groupId:        'bench-group',
    brokerHost:     '127.0.0.1',
    brokerPort:     9092,
    topics:         [TOPIC],
    maxPollRecords: BATCH_SIZE,
    pollIntervalMs: 0,
    autoCommit:     false,
    autoCommitMs:   1000,
  });

  await consumer.connect();

  console.log('\n📥 Starting consumer benchmark...');
  const consumeStart = Date.now();
  let consumed       = 0;

  await new Promise<void>(resolve => {
    consumer.subscribe(async (_topic, _partition, _message) => {
      consumed++;
      if (consumed >= MESSAGES) resolve();
    });
    setTimeout(resolve, 30_000); // timeout after 30s
  });

  const consumeTime       = Date.now() - consumeStart;
  const consumeThroughput = Math.round(consumed / (consumeTime / 1000));

  console.log(`\n✅ Consumer Results:`);
  console.log(`   Messages:    ${consumed.toLocaleString()}`);
  console.log(`   Time:        ${consumeTime}ms`);
  console.log(`   Throughput:  ${consumeThroughput.toLocaleString()} msg/sec`);

  await consumer.stop();

  // ── Summary ───────────────────────────────────────────────
  console.log('\n════════════════════════════════════════════');
  console.log('                 SUMMARY                    ');
  console.log('════════════════════════════════════════════');
  console.log(`Produce throughput: ${produceThroughput.toLocaleString()} msg/sec`);
  console.log(`Consume throughput: ${consumeThroughput.toLocaleString()} msg/sec`);
  console.log(`Payload size:       ~100 bytes`);
  console.log('════════════════════════════════════════════\n');

  process.exit(0);
};

bench().catch(err => {
  console.error('Benchmark failed:', err.message);
  process.exit(1);
});
