import { Broker } from './Broker';
import { logger }  from '../utils/logger';
import path        from 'path';

const BROKER_ID   = parseInt(process.env.BROKER_ID   ?? '1');
const BROKER_HOST = process.env.BROKER_HOST ?? '127.0.0.1';
const BROKER_PORT = parseInt(process.env.BROKER_PORT ?? '9092');
const DATA_DIR    = process.env.DATA_DIR    ?? path.join(process.cwd(), 'data');

const broker = new Broker({
  id:      BROKER_ID,
  host:    BROKER_HOST,
  port:    BROKER_PORT,
  dataDir: DATA_DIR,
  peers:   [],
});

broker.start().then(() => {
  logger.info('═══════════════════════════════════════');
  logger.info('   Mini Kafka Broker is running!       ');
  logger.info('═══════════════════════════════════════');
  logger.info(`Broker ID:   ${BROKER_ID}`);
  logger.info(`Listening:   ${BROKER_HOST}:${BROKER_PORT}`);
  logger.info(`Data dir:    ${DATA_DIR}`);
  logger.info('');
  logger.info('Default topics created:');
  logger.info('  payments      (3 partitions)');
  logger.info('  events        (3 partitions)');
  logger.info('  notifications (2 partitions)');
  logger.info('═══════════════════════════════════════');
}).catch(err => {
  logger.error('Failed to start broker', { error: err.message });
  process.exit(1);
});

process.on('SIGINT',  async () => { await broker.stop(); process.exit(0); });
process.on('SIGTERM', async () => { await broker.stop(); process.exit(0); });
