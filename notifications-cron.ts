/**
 * ═══════════════════════════════════════════════════════════════════
 * AGENDADOR DO CRON DE NOTIFICAÇÕES DO CRM (/api/notifications/cron)
 * ═══════════════════════════════════════════════════════════════════
 *
 * Reabilita, na MESMA infraestrutura deste servidor (Render + keep-alive
 * do cron-job.org), o disparo diário do cron de notificações do CRM —
 * incluindo os LEMBRETES DE FOLLOW-UP DO TELEGRAM (o bot lembra o
 * responsável de retomar contato com clientes cujo período de
 * atualização venceu; ver src/lib/telegram-followup.ts no crm-pro).
 *
 * Por que aqui: a rota GET /api/notifications/cron do CRM (Bearer
 * CRON_SECRET) verifica agendas próximas, lembretes vencidos e o
 * follow-up Telegram, mas não tem agendador próprio — o Vercel Cron
 * que existia no vercel.json foi removido e nenhum serviço externo
 * foi configurado. Este módulo é o agendador, rodando no serviço que
 * já está vivo 24/7.
 *
 * Comportamento:
 *   - 1 execução por dia no horário configurado (padrão 08:00,
 *     America/Sao_Paulo). O check de "agendamentos próximos" no CRM
 *     NÃO tem dedupe — frequência maior reenviaria e-mails a cada
 *     run; o fluxo diário é o desenho original da rota.
 *   - Catch-up no boot: se o horário de hoje já passou e o dia ainda
 *     não rodou, executa imediatamente (deploy/restart não perde o
 *     dia; o primeiro run após definir o CRON_SECRET acontece por
 *     esse caminho, sem esperar o dia seguinte).
 *   - Estado persistido na tabela mínima `_socket_cron_state` (mesmo
 *     banco, CREATE TABLE IF NOT EXISTS, fora do Prisma) — garante no
 *     máximo 1 run por dia MESMO após restarts. Sem acesso ao banco,
 *     degrada para memória (o dedupe diário de follow-up/lembretes no
 *     CRM continua valendo; só agendas poderia repetir no mesmo dia).
 *   - Falha de rede/5xx/401 não marca o dia: nova tentativa a cada
 *     10 min até o fim do dia, em single-flight (nunca sobrepõe runs).
 *   - Sem CRON_SECRET o agendador fica INATIVO com log claro; o
 *     realtime (função principal deste servidor) não é afetado.
 *
 * Variáveis de ambiente:
 *   CRON_SECRET                (obrigatório p/ ativar) — MESMO valor
 *                              configurado na Vercel do crm-pro
 *   NOTIFICATIONS_CRON_URL     (opcional) — padrão: ${CRM_API_URL}/api/notifications/cron
 *   NOTIFICATIONS_CRON_HOUR    (opcional) — hora em São Paulo (0-23, padrão 8)
 *   NOTIFICATIONS_CRON_MINUTE  (opcional) — minuto (0-59, padrão 0)
 * ═══════════════════════════════════════════════════════════════════
 */

import { Client } from 'pg';

const TZ_LABEL = 'America/Sao_Paulo';
const STATE_TABLE = '_socket_cron_state';
const STATE_KEY = 'notifications_cron_last_success_day';

/** Intervalo mínimo entre tentativas no mesmo dia (falha anterior). */
const RETRY_INTERVAL_MS = 10 * 60 * 1000;
/** Timeout do fetch — função Vercel pode demorar (cold start + 3 checks). */
const FETCH_TIMEOUT_MS = 60 * 1000;
const TICK_MS = 60 * 1000;

let ticker: NodeJS.Timeout | null = null;
let running = false;
let lastAttemptAt = 0;
/** Dia (YYYY-MM-DD em São Paulo) do último run com sucesso. */
let lastSuccessDay = '';

// ─── Configuração ────────────────────────────────────────────────

function clampInt(raw: string | undefined, min: number, max: number, fallback: number): number {
  const n = parseInt(String(raw ?? ''), 10);
  if (!Number.isFinite(n) || n < min || n > max) return fallback;
  return n;
}

function pad2(n: number): string {
  return String(n).padStart(2, '0');
}

interface CronConfig {
  secret: string;
  url: string;
  hour: number;
  minute: number;
}

function cronConfig(): CronConfig {
  const crmBase = (process.env.CRM_API_URL || 'http://localhost:3000').replace(/\/$/, '');
  return {
    secret: process.env.CRON_SECRET || '',
    url: process.env.NOTIFICATIONS_CRON_URL || `${crmBase}/api/notifications/cron`,
    hour: clampInt(process.env.NOTIFICATIONS_CRON_HOUR, 0, 23, 8),
    minute: clampInt(process.env.NOTIFICATIONS_CRON_MINUTE, 0, 59, 0),
  };
}

// ─── Relógio em São Paulo (sem dependências) ─────────────────────

export interface SpLocalParts {
  /** YYYY-MM-DD no fuso de São Paulo. */
  dateKey: string;
  /** Minutos desde a meia-noite local (0-1439). */
  minutesOfDay: number;
}

export function spLocalParts(now: Date): SpLocalParts {
  const fmt = new Intl.DateTimeFormat('en-CA', {
    timeZone: TZ_LABEL,
    year: 'numeric',
    month: '2-digit',
    day: '2-digit',
    hour: '2-digit',
    minute: '2-digit',
    hourCycle: 'h23',
  });
  const get = (type: Intl.DateTimeFormatPartTypes): string =>
    fmt.formatToParts(now).find((p) => p.type === type)?.value ?? '';
  const hh = clampInt(get('hour'), 0, 24, 0);
  const mm = clampInt(get('minute'), 0, 59, 0);
  // Alguns runtimes produzem "24" com h23 na virada do dia — normaliza.
  const hhNorm = hh === 24 ? 0 : hh;
  return {
    dateKey: `${get('year')}-${get('month')}-${get('day')}`,
    minutesOfDay: hhNorm * 60 + mm,
  };
}

// ─── Estado persistido (tabela mínima, fora do Prisma) ───────────

async function withPg<T>(fn: (client: Client) => Promise<T>): Promise<T> {
  const client = new Client({ connectionString: process.env.DATABASE_URL });
  await client.connect();
  try {
    return await fn(client);
  } finally {
    await client.end().catch(() => {});
  }
}

async function loadState(): Promise<void> {
  try {
    const day = await withPg(async (c) => {
      await c.query(
        `CREATE TABLE IF NOT EXISTS ${STATE_TABLE} (
           key text PRIMARY KEY,
           value text NOT NULL,
           updated_at timestamptz NOT NULL DEFAULT now()
         )`
      );
      const r = await c.query<{ value: string }>(
        `SELECT value FROM ${STATE_TABLE} WHERE key = $1`,
        [STATE_KEY]
      );
      return r.rows[0]?.value ?? '';
    });
    if (day) lastSuccessDay = day;
    if (lastSuccessDay) {
      console.log(`[NOTIFICATIONS-CRON] Último run com sucesso: ${lastSuccessDay}`);
    }
  } catch (err) {
    console.warn(
      '[NOTIFICATIONS-CRON] Estado persistido indisponível — usando memória:',
      err instanceof Error ? err.message : String(err)
    );
  }
}

async function saveState(day: string): Promise<void> {
  try {
    await withPg(async (c) => {
      await c.query(
        `INSERT INTO ${STATE_TABLE} (key, value, updated_at)
         VALUES ($1, $2, now())
         ON CONFLICT (key) DO UPDATE SET value = $2, updated_at = now()`,
        [STATE_KEY, day]
      );
    });
  } catch (err) {
    console.warn(
      '[NOTIFICATIONS-CRON] Falha ao persistir estado (seguindo em memória):',
      err instanceof Error ? err.message : String(err)
    );
  }
}

// ─── Resposta do CRM (shape da rota /api/notifications/cron) ─────

interface CronResponse {
  success?: boolean;
  schedules?: { checked?: number; notified?: number };
  reminders?: { checked?: number; notified?: number };
  followUps?: {
    clientsChecked?: number;
    clientsOverdue?: number;
    clientsNotified?: number;
    usersNotified?: number;
    usersWithoutTelegram?: number;
    skippedAlreadyReminded?: number;
    deliveryFailures?: Array<{ userId: string; errorCode: string }>;
  } | null;
}

function summarize(body: CronResponse | null): string {
  if (!body) return 'resposta sem JSON';
  const f = body.followUps;
  const failures = f?.deliveryFailures ?? [];
  const detail = failures.map((d) => `${d.userId}: ${d.errorCode}`).join(', ');
  return (
    `agendas: ${body.schedules?.notified ?? 0} notificação(ões) · ` +
    `lembretes: ${body.reminders?.notified ?? 0} · ` +
    `follow-up Telegram: ${f?.clientsNotified ?? 0} cliente(s)/${f?.usersNotified ?? 0} usuário(s) ` +
    `(vencidos: ${f?.clientsOverdue ?? 0}, sem Telegram: ${f?.usersWithoutTelegram ?? 0}, ` +
    `falhas de entrega: ${failures.length}` +
    (detail ? ` [${detail}]` : '') +
    ')'
  );
}

// ─── Execução ────────────────────────────────────────────────────

async function runOnce(day: string): Promise<void> {
  running = true;
  lastAttemptAt = Date.now();
  const cfg = cronConfig();
  try {
    const res = await fetch(cfg.url, {
      headers: { Authorization: `Bearer ${cfg.secret}` },
      signal: AbortSignal.timeout(FETCH_TIMEOUT_MS),
    });

    if (res.ok) {
      const body = (await res.json().catch(() => null)) as CronResponse | null;
      lastSuccessDay = day;
      await saveState(day);
      console.log(`[NOTIFICATIONS-CRON] ✓ run ${day} concluído — ${summarize(body)}`);
    } else if (res.status === 401 || res.status === 403) {
      console.error(
        `[NOTIFICATIONS-CRON] ✗ HTTP ${res.status} — CRON_SECRET deste servidor DIVERGE do CRON_SECRET da ` +
          `Vercel (crm-pro). Corrija a env var no Render; novas tentativas a cada ${RETRY_INTERVAL_MS / 60000} min.`
      );
    } else {
      console.error(
        `[NOTIFICATIONS-CRON] ✗ HTTP ${res.status} — nova tentativa em ${RETRY_INTERVAL_MS / 60000} min`
      );
    }
  } catch (err) {
    console.error(
      `[NOTIFICATIONS-CRON] ✗ falha de rede/timeout: ${
        err instanceof Error ? err.message : String(err)
      } — nova tentativa em ${RETRY_INTERVAL_MS / 60000} min`
    );
  } finally {
    running = false;
  }
}

function tick(): void {
  const cfg = cronConfig();
  if (!cfg.secret) return;
  if (running) return;

  const now = new Date();
  const { dateKey, minutesOfDay } = spLocalParts(now);
  const scheduled = cfg.hour * 60 + cfg.minute;

  if (minutesOfDay < scheduled) return; // horário de hoje ainda não chegou
  if (lastSuccessDay === dateKey) return; // hoje já rodou com sucesso
  if (Date.now() - lastAttemptAt < RETRY_INTERVAL_MS) return; // throttle entre tentativas

  void runOnce(dateKey);
}

// ─── Ciclo de vida ───────────────────────────────────────────────

export function startNotificationsCronScheduler(): void {
  const cfg = cronConfig();
  if (!cfg.secret) {
    console.warn(
      '[NOTIFICATIONS-CRON] CRON_SECRET ausente — agendador INATIVO (follow-up Telegram, agendas e lembretes não serão disparados por este servidor). O realtime continua normal.'
    );
    return;
  }

  console.log(
    `[NOTIFICATIONS-CRON] Ativo — GET ${cfg.url} 1x/dia às ${pad2(cfg.hour)}:${pad2(cfg.minute)} (${TZ_LABEL}), ` +
      `com catch-up no boot e retry a cada ${RETRY_INTERVAL_MS / 60000} min`
  );

  // Estado persistido + catch-up imediato (se o horário de hoje já passou).
  void (async () => {
    await loadState();
    lastAttemptAt = 0;
    tick();
  })();

  ticker = setInterval(() => tick(), TICK_MS);
  // Não segura o processo pelo timer (o Socket.io já mantém o event loop).
  ticker.unref();
}

export function stopNotificationsCronScheduler(): void {
  if (ticker) {
    clearInterval(ticker);
    ticker = null;
  }
}
