import dotenv from 'dotenv';
import amqp from 'amqplib';
import { Kafka } from 'kafkajs';

dotenv.config();

const RABBITMQ_URL = process.env.RABBITMQ_URL || 'amqp://localhost:5672';
const KAFKA_BROKER = process.env.KAFKA_BROKER || 'localhost:9092';
const EXCHANGE = 'chat_messages';
const AUDIT_QUEUE = 'audit_bridge';
const AUDIT_TOPIC = 'message_audit_log';

async function init() {
  const kafka = new Kafka({ clientId: 'audit_bridge', brokers: [KAFKA_BROKER] });
  const producer = kafka.producer();
  const admin = kafka.admin();
  await admin.connect();
  const topics = await admin.listTopics();
  if (!topics.includes(AUDIT_TOPIC)) {
    await admin.createTopics({ topics: [{ topic: AUDIT_TOPIC, numPartitions: 1, replicationFactor: 1 }] });
    console.log('[audit_bridge] Creado tópico message_audit_log');
  }
  await admin.disconnect();
  await producer.connect();

  const conn = await amqp.connect(RABBITMQ_URL);
  const channel = await conn.createChannel();
  await channel.assertExchange(EXCHANGE, 'topic', { durable: true });
  await channel.assertQueue(AUDIT_QUEUE, { durable: true });
  await channel.bindQueue(AUDIT_QUEUE, EXCHANGE, '#');
  await channel.consume(AUDIT_QUEUE, async (msg) => {
    if (!msg) return;
    try {
      const content = msg.content.toString();
      let key = undefined;
      try {
        const parsed = JSON.parse(content);
        key = String(parsed.group || 'unknown');
      } catch {}
      await producer.send({ topic: AUDIT_TOPIC, messages: [{ key, value: content }] });
      channel.ack(msg);
    } catch (e) {
      console.error('[audit_bridge] Error reenviando a Kafka', e);
      channel.nack(msg, false, true);
    }
  });
  console.log('[audit_bridge] puente RabbitMQ→Kafka listo');
}

init().catch((err) => {
  console.error('[audit_bridge] No pudo iniciar', err);
  process.exit(1);
});