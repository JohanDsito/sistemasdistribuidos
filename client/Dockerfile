FROM node:18-alpine

WORKDIR /app

# Copia los archivos del cliente
COPY server.js .
COPY chat.html .

# Instala dependencias si tu server.js usa algún require()
# Si NO usas dependencias, puedes borrar esto
# RUN npm install

EXPOSE 8090

CMD ["node", "server.js"]
