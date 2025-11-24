# Stream-Chat (Node.js, RabbitMQ + Kafka)

Arquitectura de referencia para un chat grupal en tiempo real con dos flujos:

- Flujo crítico (mensajes): RabbitMQ `chat_messages` (topic) + colas duraderas por grupo.
- Flujo efímero (typing): Kafka `typing_events` + `typing_processor` que debounc-ea y publica estados a RabbitMQ `status_updates` (fanout).

Servicios:

- `chat_api` (HTTP) → publica mensajes reales en RabbitMQ.
- `typing_api` (HTTP) → publica eventos `typing` en Kafka.
- `chat_backend` (WebSocket :8081) → consume mensajes desde RabbitMQ y distribuye.
- `typing_processor` (Kafka→RabbitMQ) → procesa estados y publica en `status_updates`.
- `status_backend` (WebSocket :8082) → distribuye estados `typing` procesados.
- `audit_bridge` (RabbitMQ→Kafka) → reenvía mensajes a `message_audit_log`.
- `analytics_service` (Kafka consumer) → ejemplo de consumidor analítico.
- `client` → `chat.html` con doble WebSocket.

## Desarrollo local (sin Docker)

1. Instala RabbitMQ y Kafka/Zookeeper localmente o usa Docker.
2. Ajusta variables de entorno en cada servicio si no usas Docker.
3. Instala dependencias y ejecuta cada servicio:
   - `cd services/<service>` → `npm install` → `node index.js`
4. Cliente: `node client/server.js` y abre `http://localhost:8090`.

## Docker Compose

```bash
docker compose up --build
```

Panel RabbitMQ: `http://localhost:15672` (user/pass por defecto: guest/guest)

## Endpoints

- `POST http://localhost:3001/message` → `{ userId, group, content }`
- `POST http://localhost:3002/typing` → `{ userId, group }`

## WebSockets

- Mensajes: `ws://localhost:8081`
- Estados typing: `ws://localhost:8082`