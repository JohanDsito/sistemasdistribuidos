import dotenv from 'dotenv';
import amqp from 'amqplib';
import { Kafka } from 'kafkajs';

dotenv.config();

const KAFKA_BROKER = process.env.KAFKA_BROKER || 'localhost:9092';
const RABBITMQ_URL = process.env.RABBITMQ_URL || 'amqp://localhost:5672';
const INPUT_TOPIC = 'typing_events';
const OUTPUT_EXCHANGE = 'status_updates';

const kafka = new Kafka({ clientId: 'typing_processor', brokers: [KAFKA_BROKER] });
const consumer = kafka.consumer({ groupId: 'typing_processor_group' });

let channel;
const lastTs = new Map(); // key: group:userId -> ts
const lastStatus = new Map(); // key -> 'TYPING' | 'STOPPED'

async function initRabbit() {
  const conn = await amqp.connect(RABBITMQ_URL);
  channel = await conn.createChannel();
  await channel.assertExchange(OUTPUT_EXCHANGE, 'fanout', { durable: true });
  console.log('[typing_processor] RabbitMQ listo');
}

function publishStatus(group, userId, status) {
  const payload = { group, userId, status, ts: Date.now() };
  channel.publish(OUTPUT_EXCHANGE, '', Buffer.from(JSON.stringify(payload)), {
    persistent: false
  });
}

async function initKafka() {
  const admin = kafka.admin();
  await admin.connect();
  const topics = await admin.listTopics();
  if (!topics.includes(INPUT_TOPIC)) {
    await admin.createTopics({ topics: [{ topic: INPUT_TOPIC, numPartitions: 1, replicationFactor: 1 }] });
    console.log('[typing_processor] Creado tópico typing_events');
  }
  await admin.disconnect();

  await consumer.connect();
  await consumer.subscribe({ topic: INPUT_TOPIC, fromBeginning: false });
  await consumer.run({
    eachMessage: async ({ message }) => {
      try {
        const evt = JSON.parse(message.value.toString());
        const key = `${evt.group}:${evt.userId}`;
        lastTs.set(key, evt.ts);
        if (lastStatus.get(key) !== 'TYPING') {
          lastStatus.set(key, 'TYPING');
          publishStatus(evt.group, evt.userId, 'TYPING');
        }
      } catch (e) {
        console.error('[typing_processor] Error procesando evento', e);
      }
    }
  });
  console.log('[typing_processor] Kafka consumidor listo');
}

setInterval(() => {
  const now = Date.now();
  for (const [key, ts] of lastTs.entries()) {
    if (now - ts > 3000) {
      if (lastStatus.get(key) !== 'STOPPED') {
        lastStatus.set(key, 'STOPPED');
        const [group, userId] = key.split(':');
        publishStatus(group, userId, 'STOPPED');
      }
    }
  }
}, 1000);

Promise.all([initRabbit(), initKafka()]).catch((err) => {
  console.error('[typing_processor] No pudo iniciar', err);
  process.exit(1);
});