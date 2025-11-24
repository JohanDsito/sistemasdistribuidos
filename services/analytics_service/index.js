import dotenv from 'dotenv';
import { Kafka } from 'kafkajs';

dotenv.config();

const KAFKA_BROKER = process.env.KAFKA_BROKER || 'localhost:9092';
const TOPIC = 'message_audit_log';

const kafka = new Kafka({ clientId: 'analytics_service', brokers: [KAFKA_BROKER] });
const consumer = kafka.consumer({ groupId: 'analytics_service_group' });

const countsByGroup = new Map();

async function init() {
  await consumer.connect();
  await consumer.subscribe({ topic: TOPIC, fromBeginning: false });
  await consumer.run({
    eachMessage: async ({ message }) => {
      try {
        const m = JSON.parse(message.value.toString());
        const group = m.group || 'unknown';
        countsByGroup.set(group, (countsByGroup.get(group) || 0) + 1);
      } catch (e) {
        // ignora parseos fallidos
      }
    }
  });
  console.log('[analytics_service] consumiendo message_audit_log');
}

setInterval(() => {
  const summary = Array.from(countsByGroup.entries())
    .map(([g, c]) => `${g}: ${c}`)
    .join(' | ');
  console.log(`[analytics_service] resumen últimos 5s: ${summary || 'sin datos'}`);
  countsByGroup.clear();
}, 5000);

init().catch((err) => {
  console.error('[analytics_service] No pudo iniciar', err);
  process.exit(1);
});