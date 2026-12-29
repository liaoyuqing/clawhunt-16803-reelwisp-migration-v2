FROM node:18-bookworm-slim
WORKDIR /app
COPY package.json server.js ./
RUN npm install --omit=dev --no-audit --no-fund
ENV TZ=UTC NODE_ENV=production
USER node
EXPOSE 8080
CMD ["node", "server.js"]
