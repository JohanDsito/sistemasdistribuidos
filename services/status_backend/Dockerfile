FROM node:18-alpine
WORKDIR /app
COPY package.json ./
RUN npm install --production
COPY index.js ./
ENV WS_PORT=8082
CMD ["node", "index.js"]