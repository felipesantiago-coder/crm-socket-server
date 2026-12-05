# crm-socket-server

Servidor Socket.io (LISTEN/NOTIFY → WebSocket) do CRM-Pro.

Fonte da verdade: [felipesantiago-coder/crm-pro](https://github.com/felipesantiago-coder/crm-pro) em `src/lib/realtime/socket-server/`. Este espelho público existe para o deploy no Render (repo privado não é fetchable sem GitHub App).

## Variáveis de ambiente

| Variável | Uso |
| --- | --- |
| `DATABASE_URL` | Session pooler 5432 (LISTEN exige sessão estável) |
| `CRM_API_URL` | URL base do CRM (ex.: https://crm-pro.site) |
| `CORS_ORIGIN` | Origens permitidas, separadas por vírgula |
| `SOCKET_SECRET` | Opcional — fallback de auth para integrações |
| `CRON_SECRET` | Opcional — ativa o agendador diário do cron de notificações (MESMO valor configurado na Vercel do crm-pro) |

## Agendador do cron de notificações (`notifications-cron.ts`)

Com `CRON_SECRET` definido, este servidor também dispara 1x/dia (padrão
08:00 America/Sao_Paulo; configurável via `NOTIFICATIONS_CRON_HOUR` e
`NOTIFICATIONS_CRON_MINUTE`) o endpoint `GET ${CRM_API_URL}/api/notifications/cron`
(`Authorization: Bearer CRON_SECRET`), que verifica:

1. Agendamentos de visitas próximos (próximas 24h)
2. Lembretes vencidos
3. **Follow-up do Telegram** — clientes com o período de atualização vencido
   (base: última interação; sem interação, a criação). O bot do Telegram lembra
   o responsável de retomar o contato; dedupe diário e por ciclo são feitos
   pelo próprio CRM (`src/lib/telegram-followup.ts` no crm-pro).

Comportamento do agendador:

- **Fluxo diário** — o check de agendamentos próximos no CRM não tem dedupe,
  então frequência maior reenviaria e-mails a cada execução. 1x/dia é o
  desenho original da rota.
- **Catch-up no boot** — se o horário de hoje já passou e o dia ainda não
  rodou, executa imediatamente (deploy/restart não perde o dia; o primeiro
  run após definir o `CRON_SECRET` sai na hora).
- **No máximo 1 run por dia mesmo após restarts** — estado na tabela mínima
  `_socket_cron_state` no mesmo banco (CREATE TABLE IF NOT EXISTS, fora do
  Prisma). Sem acesso ao banco, degrada para memória.
- **Resiliência** — falha de rede/5xx não marca o dia: nova tentativa a cada
  10 min em single-flight. HTTP 401/403 loga divergência do `CRON_SECRET`
  com a Vercel explicitamente.
- **Fail-open do realtime** — sem `CRON_SECRET` o agendador fica inativo com
  log claro e o realtime (função principal) não é afetado.
