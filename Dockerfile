# ═══════════════════════════════════════════════════════════════════
# Imagem do CRM-PRO Socket.io Server
# Publicada em ghcr.io/felipesantiago-coder/crm-socket-server:latest
# pelo workflow .github/workflows/build-socket-image.yml
# ═══════════════════════════════════════════════════════════════════
FROM node:22-alpine

WORKDIR /app

COPY package.json package-lock.json ./
RUN npm ci --include=dev

COPY index.ts auth.ts notifications-cron.ts ./

# Render injeta PORT; o servidor usa process.env.PORT || 3001
CMD ["node", "--import", "tsx", "index.ts"]
