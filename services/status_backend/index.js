import dotenv from 'dotenv';
import amqp from 'amqplib';
import { WebSocketServer } from 'ws';

dotenv.config();

const RABBITMQ_URL = process.env.RABBITMQ_URL || 'amqp://localhost:5672';
const EXCHANGE = 'status_updates';
const PORT = process.env.WS_PORT || 8082;

const wss = new WebSocketServer({ port: PORT });
const clients = new Set();

wss.on('connection', (ws) => {
  clients.add(ws);
  ws.on('close', () => clients.delete(ws));
});

function broadcast(obj) {
  const data = JSON.stringify(obj);
  for (const ws of clients) {
    if (ws.readyState === ws.OPEN) {
      ws.send(data);
    }
  }
}

async function initRabbit() {
  const conn = await amqp.connect(RABBITMQ_URL);
  const channel = await conn.createChannel();
  await channel.assertExchange(EXCHANGE, 'fanout', { durable: true });
  const q = await channel.assertQueue('', { exclusive: true, durable: false });
  await channel.bindQueue(q.queue, EXCHANGE, '');
  await channel.consume(q.queue, (msg) => {
    if (msg) {
      try {
        const content = JSON.parse(msg.content.toString());
        broadcast({ type: 'status', payload: content });
        channel.ack(msg);
      } catch (e) {
        console.error('[status_backend] Error parseando mensaje', e);
        channel.nack(msg, false, false);
      }
    }
  });
  console.log(`[status_backend] WS :${PORT} listo, consumiendo status_updates`);
}

initRabbit().catch((err) => {
  console.error('[status_backend] No pudo iniciar RabbitMQ', err);
  process.exit(1);
});