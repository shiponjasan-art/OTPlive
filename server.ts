import 'dotenv/config';
import crypto from 'crypto';
import express from 'express';
import path from 'path';
import { createServer as createViteServer } from 'vite';
import {
  addNumbersBulk,
  adjustUserBalance,
  createRange,
  deleteNumbers,
  deleteRange,
  getDashboardSummary,
  getNumbersForExport,
  getPublicSettings,
  getSecrets,
  listBotUsers,
  listNumbers,
  listOtpLogs,
  listRanges,
  listWithdrawals,
  processWithdrawal,
  releaseAssignedByRange,
  releaseNumber,
  subscribeEvents,
  updatePreferences,
  updateRange,
  updateSecrets,
} from './server/store.ts';
import {
  notifyWithdrawalDecision,
  sendTestMessageToConfiguredChats,
  startTelegramPolling,
  stopTelegramPolling,
  testTelegramBotConnection,
} from './server/telegram.ts';
import {
  processOtpPipeline,
  restartAutoPoller,
  syncProvider,
} from './server/providers.ts';
import type { AuthHeaderMode, ProviderId } from './src/types.ts';

const PORT = Number(process.env.PORT || 3000);
const isProduction = process.env.NODE_ENV === 'production';

function safeEqualString(a: string, b: string): boolean {
  const bufA = Buffer.from(a, 'utf-8');
  const bufB = Buffer.from(b, 'utf-8');
  if (bufA.length !== bufB.length) return false;
  return crypto.timingSafeEqual(bufA, bufB);
}

const VALID_AUTH_MODES = new Set<AuthHeaderMode>(['bearer', 'x-api-key', 'query-key', 'query-token']);
const VALID_PROVIDERS = new Set<ProviderId>(['nexor', 'ivasms', 'custom', 'webhook', 'manual']);

async function startServer() {
  const app = express();
  app.set('trust proxy', true);
  app.use(express.json({ limit: '5mb' }));

  // Basic security headers (do NOT set X-Frame-Options because preview runs in an iframe)
  app.use((_req, res, next) => {
    res.setHeader('X-Content-Type-Options', 'nosniff');
    res.setHeader('Referrer-Policy', 'strict-origin-when-cross-origin');
    next();
  });

  // Server-Sent Events stream for real-time OTP traffic
  app.get('/api/events', (req, res) => {
    res.setHeader('Content-Type', 'text/event-stream');
    res.setHeader('Cache-Control', 'no-cache');
    res.setHeader('Connection', 'keep-alive');
    res.flushHeaders?.();

    res.write(`data: ${JSON.stringify({ type: 'connected', timestamp: new Date().toISOString() })}\n\n`);

    const unsubscribe = subscribeEvents((evt) => {
      res.write(`data: ${JSON.stringify(evt)}\n\n`);
    });

    const keepAlive = setInterval(() => {
      res.write(': ping\n\n');
    }, 25000);

    req.on('close', () => {
      clearInterval(keepAlive);
      unsubscribe();
    });
  });

  // Summary KPIs
  app.get('/api/summary', (_req, res) => {
    res.json(getDashboardSummary());
  });

  // Ranges CRUD
  app.get('/api/ranges', (_req, res) => {
    res.json(getDashboardSummary().rangeStats);
  });

  app.post('/api/ranges', (req, res) => {
    const name = typeof req.body?.name === 'string' ? req.body.name.trim() : '';
    if (!name || name.length > 80) {
      res.status(400).json({ error: 'Valid range name (1-80 characters) is required.' });
      return;
    }
    const providerRaw = String(req.body?.provider || 'nexor') as ProviderId;
    const provider: ProviderId = VALID_PROVIDERS.has(providerRaw) ? providerRaw : 'nexor';
    const reward = req.body?.rewardPerOtp !== undefined ? Number(req.body.rewardPerOtp) : undefined;
    const range = createRange({
      name,
      countryPrefix: typeof req.body?.countryPrefix === 'string' ? req.body.countryPrefix.slice(0, 12) : '',
      provider,
      rewardPerOtp: reward !== undefined && Number.isFinite(reward) && reward >= 0 && reward <= 100 ? reward : undefined,
    });
    res.status(201).json(range);
  });

  app.patch('/api/ranges/:id', (req, res) => {
    const patch: Record<string, unknown> = {};
    if (typeof req.body?.name === 'string') patch.name = req.body.name.slice(0, 80);
    if (typeof req.body?.countryPrefix === 'string') patch.countryPrefix = req.body.countryPrefix.slice(0, 12);
    if (typeof req.body?.provider === 'string' && VALID_PROVIDERS.has(req.body.provider as ProviderId)) {
      patch.provider = req.body.provider;
    }
    if (req.body?.rewardPerOtp !== undefined) {
      const r = Number(req.body.rewardPerOtp);
      if (Number.isFinite(r) && r >= 0 && r <= 100) patch.rewardPerOtp = r;
    }
    const updated = updateRange(req.params.id, patch);
    if (!updated) {
      res.status(404).json({ error: 'Range not found.' });
      return;
    }
    res.json(updated);
  });

  app.delete('/api/ranges/:id', (req, res) => {
    const removed = deleteRange(req.params.id);
    if (!removed) {
      res.status(404).json({ error: 'Range not found.' });
      return;
    }
    res.json({ ok: true });
  });

  // Numbers CRUD & Bulk Import/Export
  app.get('/api/numbers', (req, res) => {
    const result = listNumbers({
      rangeId: typeof req.query.rangeId === 'string' ? req.query.rangeId : undefined,
      status: typeof req.query.status === 'string' ? req.query.status : undefined,
      search: typeof req.query.search === 'string' ? req.query.search : undefined,
      limit: Number(req.query.limit || 100),
      offset: Number(req.query.offset || 0),
    });
    res.json(result);
  });

  app.post('/api/numbers/bulk', (req, res) => {
    const rangeId = typeof req.body?.rangeId === 'string' ? req.body.rangeId : '';
    const text = typeof req.body?.text === 'string' ? req.body.text : '';
    if (!rangeId || !listRanges().some((r) => r.id === rangeId)) {
      res.status(400).json({ error: 'Please select a valid range.' });
      return;
    }
    if (!text.trim()) {
      res.status(400).json({ error: 'No phone numbers provided.' });
      return;
    }
    const tokens = text
      .split(/[\r\n,;|\t]+/)
      .map((line: string) => line.trim())
      .filter(Boolean);
    if (tokens.length > 50000) {
      res.status(400).json({ error: 'Please upload up to 50,000 numbers per batch.' });
      return;
    }
    const result = addNumbersBulk(rangeId, tokens);
    res.status(201).json(result);
  });

  app.post('/api/numbers/:id/release', (req, res) => {
    const rec = releaseNumber(req.params.id);
    if (!rec) {
      res.status(404).json({ error: 'Number not found.' });
      return;
    }
    res.json(rec);
  });

  app.post('/api/numbers/release-assigned', (req, res) => {
    const rangeId = typeof req.body?.rangeId === 'string' ? req.body.rangeId : undefined;
    const count = releaseAssignedByRange(rangeId);
    res.json({ released: count });
  });

  app.post('/api/numbers/delete', (req, res) => {
    const ids = Array.isArray(req.body?.ids)
      ? req.body.ids.filter((id: unknown): id is string => typeof id === 'string')
      : [];
    const removed = deleteNumbers(ids);
    res.json({ removed });
  });

  app.get('/api/numbers/export', (req, res) => {
    const rangeId = typeof req.query.rangeId === 'string' ? req.query.rangeId : undefined;
    const status = typeof req.query.status === 'string' ? req.query.status : undefined;
    const rows = getNumbersForExport(rangeId, status);
    const body = rows.map((r) => r.number).join('\n');
    res.setHeader('Content-Type', 'text/plain; charset=utf-8');
    res.setHeader('Content-Disposition', 'attachment; filename="otp-numbers.txt"');
    res.send(body);
  });

  // Live Traffic / OTP logs
  app.get('/api/otp-logs', (req, res) => {
    const logs = listOtpLogs({
      rangeId: typeof req.query.rangeId === 'string' ? req.query.rangeId : undefined,
      provider: typeof req.query.provider === 'string' ? req.query.provider : undefined,
      search: typeof req.query.search === 'string' ? req.query.search : undefined,
      limit: Number(req.query.limit || 100),
    });
    res.json(logs);
  });

  // Manual OTP forward from Dashboard
  app.post('/api/otp/forward', async (req, res) => {
    const phoneNumber = typeof req.body?.phoneNumber === 'string' ? req.body.phoneNumber.trim() : '';
    const message = typeof req.body?.message === 'string' ? req.body.message.trim() : '';
    const otpCode = typeof req.body?.otpCode === 'string' ? req.body.otpCode.trim() : undefined;
    const service = typeof req.body?.service === 'string' ? req.body.service.trim() : 'Manual OTP';
    if (!phoneNumber || (!message && !otpCode)) {
      res.status(400).json({ error: 'Phone number and OTP message or code are required.' });
      return;
    }
    const result = await processOtpPipeline({
      phoneNumber,
      message: message || `Your verification code is ${otpCode}`,
      otpCode,
      service,
      provider: 'manual',
    });
    res.json(result);
  });

  // External Inbound Webhook for instant OTP pushes from SMS panels / Android forwarders
  app.post('/api/webhook/otp', async (req, res) => {
    const configuredSecret = getSecrets().webhookSecret;
    if (configuredSecret) {
      const provided = String(
        req.headers['x-webhook-secret'] || req.query.secret || req.body?.secret || ''
      );
      if (!provided || !safeEqualString(provided, configuredSecret)) {
        res.status(401).json({ error: 'Invalid webhook secret.' });
        return;
      }
    }

    const phoneNumber = String(
      req.body?.number || req.body?.phone_number || req.body?.phone || req.body?.to || ''
    ).trim();
    const message = String(
      req.body?.message || req.body?.otp_message || req.body?.text || req.body?.body || ''
    ).trim();
    const otpCode = String(req.body?.code || req.body?.otp || req.body?.otp_code || '').trim();
    const service = String(req.body?.service || req.body?.sender || req.body?.from || 'Webhook OTP').trim();
    const providerRaw = String(req.body?.provider || 'webhook') as ProviderId;
    const provider: ProviderId = VALID_PROVIDERS.has(providerRaw) ? providerRaw : 'webhook';

    if (!phoneNumber || (!message && !otpCode)) {
      res.status(400).json({ error: 'Missing phone number or message/code.' });
      return;
    }

    const out = await processOtpPipeline({
      phoneNumber,
      message: message || `OTP Code: ${otpCode}`,
      otpCode: otpCode || undefined,
      service,
      provider,
    });
    res.json({ ok: true, duplicate: out.isDuplicate, id: out.log.id, rewardCredited: out.log.rewardCredited });
  });

  // Bot Users
  app.get('/api/users', (_req, res) => {
    res.json(listBotUsers());
  });

  app.post('/api/users/:telegramId/adjust', (req, res) => {
    const tid = Number(req.params.telegramId);
    const delta = Number(req.body?.delta);
    if (!Number.isFinite(tid) || !Number.isFinite(delta) || Math.abs(delta) > 100000) {
      res.status(400).json({ error: 'Invalid user ID or adjustment amount.' });
      return;
    }
    const updated = adjustUserBalance(tid, delta);
    if (!updated) {
      res.status(404).json({ error: 'User not found.' });
      return;
    }
    res.json(updated);
  });

  // Withdrawals
  app.get('/api/withdrawals', (req, res) => {
    const status = typeof req.query.status === 'string' ? req.query.status : undefined;
    res.json(listWithdrawals(status));
  });

  app.post('/api/withdrawals/:id/process', async (req, res) => {
    const action = req.body?.action;
    if (action !== 'approved' && action !== 'rejected') {
      res.status(400).json({ error: 'Action must be approved or rejected.' });
      return;
    }
    const note = typeof req.body?.note === 'string' ? req.body.note.slice(0, 200) : undefined;
    const processed = processWithdrawal(req.params.id, action, note);
    if (!processed) {
      res.status(404).json({ error: 'Pending withdrawal not found.' });
      return;
    }
    await notifyWithdrawalDecision(processed);
    res.json(processed);
  });

  // Settings (secrets never returned in plaintext!)
  app.get('/api/settings', (_req, res) => {
    res.json(getPublicSettings());
  });

  app.post('/api/settings', (req, res) => {
    const body = req.body || {};

    updateSecrets({
      telegramBotToken: typeof body.telegramBotToken === 'string' ? body.telegramBotToken : undefined,
      clearTelegramBotToken: Boolean(body.clearTelegramBotToken),
      webhookSecret: typeof body.webhookSecret === 'string' ? body.webhookSecret : undefined,
      clearWebhookSecret: Boolean(body.clearWebhookSecret),
      nexorApiKey: typeof body.nexorApiKey === 'string' ? body.nexorApiKey : undefined,
      clearNexorApiKey: Boolean(body.clearNexorApiKey),
      ivasmsApiKey: typeof body.ivasmsApiKey === 'string' ? body.ivasmsApiKey : undefined,
      clearIvasmsApiKey: Boolean(body.clearIvasmsApiKey),
    });

    const prefPatch: Record<string, unknown> = {};
    if (typeof body.currencySymbol === 'string' && body.currencySymbol.trim()) {
      prefPatch.currencySymbol = body.currencySymbol.trim().slice(0, 5);
    }
    if (body.defaultRewardPerOtp !== undefined) {
      const r = Number(body.defaultRewardPerOtp);
      if (Number.isFinite(r) && r >= 0 && r <= 100) prefPatch.defaultRewardPerOtp = r;
    }
    if (body.minWithdrawal !== undefined) {
      const m = Number(body.minWithdrawal);
      if (Number.isFinite(m) && m >= 0 && m <= 100000) prefPatch.minWithdrawal = m;
    }
    if (typeof body.maskNumbersInPublic === 'boolean') {
      prefPatch.maskNumbersInPublic = body.maskNumbersInPublic;
    }
    if (body.pollIntervalSeconds !== undefined) {
      const s = Math.round(Number(body.pollIntervalSeconds));
      if (Number.isFinite(s) && s >= 10 && s <= 300) prefPatch.pollIntervalSeconds = s;
    }
    if (typeof body.autoPollEnabled === 'boolean') {
      prefPatch.autoPollEnabled = body.autoPollEnabled;
    }
    if (typeof body.adminChatId === 'string') prefPatch.adminChatId = body.adminChatId.trim().slice(0, 64);
    if (typeof body.groupChatId === 'string') prefPatch.groupChatId = body.groupChatId.trim().slice(0, 64);
    if (typeof body.channelChatId === 'string') prefPatch.channelChatId = body.channelChatId.trim().slice(0, 64);
    if (typeof body.groupUrl === 'string') prefPatch.groupUrl = body.groupUrl.trim().slice(0, 160);
    if (typeof body.channelUrl === 'string') prefPatch.channelUrl = body.channelUrl.trim().slice(0, 160);

    if (body.nexor && typeof body.nexor === 'object') {
      const nexorPatch: Record<string, unknown> = {};
      if (typeof body.nexor.baseUrl === 'string') nexorPatch.baseUrl = body.nexor.baseUrl.trim().slice(0, 200);
      if (typeof body.nexor.endpointPath === 'string') nexorPatch.endpointPath = body.nexor.endpointPath.trim().slice(0, 160);
      if (VALID_AUTH_MODES.has(body.nexor.authMode)) nexorPatch.authMode = body.nexor.authMode;
      if (typeof body.nexor.enabled === 'boolean') nexorPatch.enabled = body.nexor.enabled;
      prefPatch.nexor = nexorPatch;
    }

    if (body.ivasms && typeof body.ivasms === 'object') {
      const ivasmsPatch: Record<string, unknown> = {};
      if (typeof body.ivasms.baseUrl === 'string') ivasmsPatch.baseUrl = body.ivasms.baseUrl.trim().slice(0, 200);
      if (typeof body.ivasms.endpointPath === 'string') ivasmsPatch.endpointPath = body.ivasms.endpointPath.trim().slice(0, 160);
      if (VALID_AUTH_MODES.has(body.ivasms.authMode)) ivasmsPatch.authMode = body.ivasms.authMode;
      if (typeof body.ivasms.enabled === 'boolean') ivasmsPatch.enabled = body.ivasms.enabled;
      prefPatch.ivasms = ivasmsPatch;
    }

    updatePreferences(prefPatch);
    restartAutoPoller();
    res.json(getPublicSettings());
  });

  // Telegram Bot Controls
  app.post('/api/telegram/test', async (_req, res) => {
    const out = await testTelegramBotConnection();
    res.json(out);
  });

  app.post('/api/telegram/test-send', async (_req, res) => {
    const out = await sendTestMessageToConfiguredChats();
    res.json(out);
  });

  app.post('/api/telegram/start', async (_req, res) => {
    const out = await startTelegramPolling();
    res.json({ ...out, settings: getPublicSettings() });
  });

  app.post('/api/telegram/stop', (_req, res) => {
    stopTelegramPolling();
    res.json({ ok: true, settings: getPublicSettings() });
  });

  // Provider Manual Sync / Test
  app.post('/api/providers/:id/sync', async (req, res) => {
    const id = req.params.id;
    if (id !== 'nexor' && id !== 'ivasms') {
      res.status(400).json({ error: 'Unknown provider.' });
      return;
    }
    const result = await syncProvider(id);
    res.json({ ...result, settings: getPublicSettings() });
  });

  // Health check
  app.get('/api/health', (_req, res) => {
    res.json({ ok: true, uptime: process.uptime() });
  });

  // Vite middleware in dev / static files in production
  if (!isProduction) {
    const vite = await createViteServer({
      server: { middlewareMode: true },
      appType: 'spa',
    });
    app.use(vite.middlewares);
  } else {
    const distPath = path.resolve(process.cwd(), 'dist');
    app.use(express.static(distPath));
    app.get('*', (_req, res) => {
      res.sendFile(path.join(distPath, 'index.html'));
    });
  }

  app.listen(PORT, '0.0.0.0', () => {
    console.log(`OTP Bridge server running on http://localhost:${PORT}`);
    if (getSecrets().telegramBotToken) {
      startTelegramPolling().catch(() => {});
    }
    restartAutoPoller();
  });
}

startServer().catch((err) => {
  console.error('Failed to start server:', err);
  process.exit(1);
});
