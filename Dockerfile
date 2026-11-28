# syntax=docker/dockerfile:1

# --- dev: full toolchain + sources; used to build, and to run tests inside the compose network.
FROM node:24-alpine AS dev
WORKDIR /app
COPY package.json package-lock.json ./
RUN npm ci --no-audit --no-fund
COPY . .
RUN npm run build

# --- runtime: production dependencies + compiled output only. One image serves api, worker,
#     migrate and seed; the compose command selects the entry point.
FROM node:24-alpine AS runtime
ENV NODE_ENV=production
WORKDIR /app
COPY package.json package-lock.json ./
RUN npm ci --omit=dev --no-audit --no-fund && npm cache clean --force
COPY --from=dev /app/dist ./dist
COPY migrations ./migrations
USER node
CMD ["node", "dist/main.api.js"]
