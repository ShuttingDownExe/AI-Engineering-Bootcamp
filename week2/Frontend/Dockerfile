FROM node:24-alpine
WORKDIR /app

COPY package*.json ./
RUN npm ci
COPY . .

ENV environment=docker

CMD [ "npm", "run", "dev", "--", "--host", "0.0.0.0" ]