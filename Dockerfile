FROM node:22-alpine AS builder
WORKDIR /app
COPY package.json package-lock.json* ./
RUN npm ci
COPY tsconfig.json tsconfig.build.json ./
COPY src ./src
RUN npm run build

FROM node:22-alpine AS runner
WORKDIR /app
COPY --from=builder /app/package.json /app/package-lock.json* ./
RUN npm ci --omit=dev
COPY --from=builder /app/dist ./dist
COPY fixtures ./fixtures
RUN mkdir -p reports/latest
ENTRYPOINT ["node", "--enable-source-maps", "dist/cli/index.js"]
CMD ["suite", "--out", "reports/latest"]
