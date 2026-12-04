# crm-socket-server

Servidor Socket.io (LISTEN/NOTIFY → WebSocket) do CRM-Pro.

Fonte da verdade: [felipesantiago-coder/crm-pro](https://github.com/felipesantiago-coder/crm-pro) em `src/lib/realtime/socket-server/`. Este espelho público existe para o deploy no Render (repo privado não é fetchable sem GitHub App).

Variáveis de ambiente: `DATABASE_URL` (session pooler 5432), `CRM_API_URL`, `CORS_ORIGIN`.
