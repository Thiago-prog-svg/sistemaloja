const express = require('express');
const fs = require('fs/promises');
const path = require('path');
const crypto = require('crypto');

const app = express();
const PORT = Number(process.env.PORT) || 3000;
const DATA_DIR = path.join(__dirname, 'data');
const DB_FILE = path.join(DATA_DIR, 'erp-db.json');
const HTML_CANDIDATES = [
  path.join(__dirname, 'financeiro-rafaela (1) (1).html'),
  path.join(__dirname, 'financeiro-rafaela (1).html'),
];
const ERP_API_TOKEN = String(process.env.ERP_API_TOKEN || '').trim();
const APP_VERSION = '2.0.0';
const LEGACY_SYNC_STORES = ['entradas', 'saidas', 'pagamentos', 'estoque', 'perdasProducao'];
const SSE_HEARTBEAT_MS = 25000;

let writeQueue = Promise.resolve();
const sseClients = new Set();

app.use(express.json({ limit: '3mb' }));
app.use('/static', express.static(__dirname));

function nowTs() {
  return Date.now();
}

function isoDay(ts = nowTs()) {
  return new Date(ts).toISOString().slice(0, 10);
}

function toNumber(value, fallback = 0) {
  const n = Number(value);
  return Number.isFinite(n) ? n : fallback;
}

function normalizeText(value) {
  return String(value || '').trim();
}

function ensurePositiveInt(value) {
  const n = Number(value);
  return Number.isInteger(n) && n > 0 ? n : null;
}

function parsePage(value, fallback) {
  const n = Number(value);
  if (!Number.isInteger(n) || n <= 0) return fallback;
  return n;
}

function defaultDb() {
  return {
    version: APP_VERSION,
    createdAt: nowTs(),
    updatedAt: nowTs(),
    counters: {
      pedidos: 0,
      clientes: 0,
      produtos: 0,
      lancamentos: 0,
      estoqueMovimentos: 0,
      auditoria: 0,
      entradasLegacy: 0,
      saidasLegacy: 0,
      pagamentosLegacy: 0,
      estoqueLegacy: 0,
      perdasProducaoLegacy: 0,
    },
    pedidos: [],
    entradas: [],
    saidas: [],
    pagamentos: [],
    estoque: [],
    perdasProducao: [],
    clientes: [],
    produtos: [],
    financeiroLancamentos: [],
    estoqueMovimentos: [],
    auditLogs: [],
    configuracoes: {
      empresa: {
        nome: 'Minha Empresa',
        documento: '',
        moeda: 'BRL',
        timezone: 'America/Sao_Paulo',
      },
      metas: {
        metaBase: '0',
        metaIdeal: '0',
        metaDiaria: '0',
        metaPedidosDigitais: '0',
      },
    },
  };
}

function mergeWithDefaultDb(db) {
  const base = defaultDb();
  const merged = {
    ...base,
    ...(db && typeof db === 'object' ? db : {}),
  };
  merged.counters = { ...base.counters, ...(merged.counters || {}) };
  merged.configuracoes = { ...base.configuracoes, ...(merged.configuracoes || {}) };
  merged.configuracoes.empresa = { ...base.configuracoes.empresa, ...(merged.configuracoes.empresa || {}) };
  merged.configuracoes.metas = { ...base.configuracoes.metas, ...(merged.configuracoes.metas || {}) };
  if (!Array.isArray(merged.pedidos)) merged.pedidos = [];
  if (!Array.isArray(merged.entradas)) merged.entradas = [];
  if (!Array.isArray(merged.saidas)) merged.saidas = [];
  if (!Array.isArray(merged.pagamentos)) merged.pagamentos = [];
  if (!Array.isArray(merged.estoque)) merged.estoque = [];
  if (!Array.isArray(merged.perdasProducao)) merged.perdasProducao = [];
  if (!Array.isArray(merged.clientes)) merged.clientes = [];
  if (!Array.isArray(merged.produtos)) merged.produtos = [];
  if (!Array.isArray(merged.financeiroLancamentos)) merged.financeiroLancamentos = [];
  if (!Array.isArray(merged.estoqueMovimentos)) merged.estoqueMovimentos = [];
  if (!Array.isArray(merged.auditLogs)) merged.auditLogs = [];
  return merged;
}

async function ensureDbFile() {
  await fs.mkdir(DATA_DIR, { recursive: true });
  try {
    await fs.access(DB_FILE);
  } catch {
    await fs.writeFile(DB_FILE, JSON.stringify(defaultDb(), null, 2), 'utf8');
  }
}

async function readDb() {
  await ensureDbFile();
  const raw = await fs.readFile(DB_FILE, 'utf8');
  try {
    const parsed = JSON.parse(raw);
    return mergeWithDefaultDb(parsed);
  } catch {
    return defaultDb();
  }
}

async function writeDb(db) {
  const nextDb = mergeWithDefaultDb(db);
  nextDb.updatedAt = nowTs();
  const tmpFile = `${DB_FILE}.tmp`;
  await fs.writeFile(tmpFile, JSON.stringify(nextDb, null, 2), 'utf8');
  await fs.rename(tmpFile, DB_FILE);
}

function withDbWrite(mutator) {
  writeQueue = writeQueue.then(async () => {
    const db = await readDb();
    const result = await mutator(db);
    await writeDb(db);
    return result;
  });
  return writeQueue;
}

function nextId(db, scope) {
  const current = toNumber(db.counters[scope], 0);
  const next = current + 1;
  db.counters[scope] = next;
  return next;
}

function extractActor(req) {
  return normalizeText(req.header('x-actor') || req.ip || 'system');
}

function registerAudit(db, req, action, entity, entityId, payload) {
  const id = nextId(db, 'auditoria');
  db.auditLogs.push({
    id,
    action: normalizeText(action),
    entity: normalizeText(entity),
    entityId: entityId ?? null,
    actor: extractActor(req),
    requestId: req.requestId || null,
    payload: payload || null,
    createdAt: nowTs(),
  });
  if (db.auditLogs.length > 5000) {
    db.auditLogs.splice(0, db.auditLogs.length - 5000);
  }
}

function requireWriteAuth(req, res, next) {
  if (!ERP_API_TOKEN) {
    next();
    return;
  }
  const method = String(req.method || '').toUpperCase();
  if (method === 'GET' || method === 'HEAD' || method === 'OPTIONS') {
    next();
    return;
  }
  const token = normalizeText(req.header('x-api-token'));
  if (!token || token !== ERP_API_TOKEN) {
    res.status(401).json({
      error: 'Nao autorizado.',
      message: 'Informe o cabecalho x-api-token para operacoes de escrita.',
    });
    return;
  }
  next();
}

function normalizePedidoPayload(payload, now) {
  const pedido = payload && typeof payload === 'object' ? { ...payload } : {};
  pedido.updatedAt = Number.isFinite(Number(pedido.updatedAt)) ? Number(pedido.updatedAt) : now;
  pedido.createdAt = Number.isFinite(Number(pedido.createdAt)) ? Number(pedido.createdAt) : now;
  if (!pedido.dataPedido) {
    pedido.dataPedido = isoDay(now);
  }
  return pedido;
}

function isMonthMatch(isoDate, year, month) {
  if (!isoDate || typeof isoDate !== 'string') return false;
  const y = Number(isoDate.slice(0, 4));
  const m = Number(isoDate.slice(5, 7));
  return y === year && m === month;
}

function moneyRound(value) {
  return Math.round(toNumber(value, 0) * 100) / 100;
}

function normalizeLegacyStoreName(value) {
  const store = normalizeText(value);
  return LEGACY_SYNC_STORES.includes(store) ? store : null;
}

function counterKeyForStore(store) {
  if (store === 'entradas') return 'entradasLegacy';
  if (store === 'saidas') return 'saidasLegacy';
  if (store === 'pagamentos') return 'pagamentosLegacy';
  if (store === 'estoque') return 'estoqueLegacy';
  if (store === 'perdasProducao') return 'perdasProducaoLegacy';
  return null;
}

function nextIdForStore(db, store) {
  const key = counterKeyForStore(store);
  if (!key) return null;
  if (!Number.isInteger(db.counters[key]) || db.counters[key] < 0) {
    db.counters[key] = 0;
  }
  const maxId = (db[store] || []).reduce((max, item) => Math.max(max, toNumber(item?.id, 0)), 0);
  if (db.counters[key] < maxId) {
    db.counters[key] = maxId;
  }
  db.counters[key] += 1;
  return db.counters[key];
}

function normalizeMetas(payload, current) {
  const src = payload && typeof payload === 'object' ? payload : {};
  const prev = current && typeof current === 'object' ? current : {};
  return {
    metaBase: normalizeText(src.metaBase ?? prev.metaBase ?? '0') || '0',
    metaIdeal: normalizeText(src.metaIdeal ?? prev.metaIdeal ?? '0') || '0',
    metaDiaria: normalizeText(src.metaDiaria ?? prev.metaDiaria ?? '0') || '0',
    metaPedidosDigitais: normalizeText(src.metaPedidosDigitais ?? prev.metaPedidosDigitais ?? '0') || '0',
  };
}

function sendSseEvent(res, type, payload) {
  const safeType = normalizeText(type) || 'message';
  res.write(`event: ${safeType}\n`);
  res.write(`data: ${JSON.stringify(payload || {})}\n\n`);
}

function broadcastEvent(type, payload = {}) {
  if (sseClients.size === 0) return;
  const eventPayload = {
    ...payload,
    ts: nowTs(),
    type: normalizeText(type) || 'message',
  };
  for (const client of sseClients) {
    try {
      sendSseEvent(client, eventPayload.type, eventPayload);
    } catch {}
  }
}

async function resolveMainHtml() {
  for (const candidate of HTML_CANDIDATES) {
    try {
      await fs.access(candidate);
      return candidate;
    } catch {}
  }
  return null;
}

app.use((req, res, next) => {
  req.requestId = req.header('x-request-id') || crypto.randomUUID();
  res.setHeader('x-request-id', req.requestId);
  next();
});

app.use('/api', requireWriteAuth);

app.get('/api/events', (req, res) => {
  res.setHeader('Content-Type', 'text/event-stream');
  res.setHeader('Cache-Control', 'no-cache, no-transform');
  res.setHeader('Connection', 'keep-alive');
  res.flushHeaders?.();
  res.write('retry: 3000\n\n');
  sseClients.add(res);
  sendSseEvent(res, 'connected', { ok: true, ts: nowTs(), requestId: req.requestId });
  const heartbeat = setInterval(() => {
    try {
      res.write(': ping\n\n');
    } catch {}
  }, SSE_HEARTBEAT_MS);
  req.on('close', () => {
    clearInterval(heartbeat);
    sseClients.delete(res);
  });
});

app.get('/api/health', async (_req, res) => {
  const db = await readDb();
  res.json({
    ok: true,
    ts: nowTs(),
    version: APP_VERSION,
    storage: 'json',
    records: {
      pedidos: db.pedidos.length,
      entradas: db.entradas.length,
      saidas: db.saidas.length,
      pagamentos: db.pagamentos.length,
      estoque: db.estoque.length,
      perdasProducao: db.perdasProducao.length,
      clientes: db.clientes.length,
      produtos: db.produtos.length,
      financeiroLancamentos: db.financeiroLancamentos.length,
    },
  });
});

app.get('/api/config/metas', async (_req, res) => {
  const db = await readDb();
  const metas = normalizeMetas(db.configuracoes?.metas, {});
  res.json(metas);
});

app.put('/api/config/metas', async (req, res) => {
  try {
    const metas = await withDbWrite((db) => {
      db.configuracoes = db.configuracoes || {};
      db.configuracoes.metas = normalizeMetas(req.body, db.configuracoes.metas);
      registerAudit(db, req, 'update', 'configuracoes_metas', null, db.configuracoes.metas);
      return { ...db.configuracoes.metas };
    });
    broadcastEvent('metas-changed', { metas });
    res.json(metas);
  } catch (error) {
    res.status(500).json({ error: 'Falha ao atualizar metas.' });
  }
});

app.get('/api/sync/store/:store', async (req, res) => {
  const store = normalizeLegacyStoreName(req.params.store);
  if (!store) {
    res.status(400).json({ error: 'Store invalida.' });
    return;
  }
  const db = await readDb();
  const items = (db[store] || []).slice().sort((a, b) => toNumber(a.id) - toNumber(b.id));
  res.json(items);
});

app.post('/api/sync/store/:store', async (req, res) => {
  const store = normalizeLegacyStoreName(req.params.store);
  if (!store) {
    res.status(400).json({ error: 'Store invalida.' });
    return;
  }
  try {
    const now = nowTs();
    const created = await withDbWrite((db) => {
      const payload = req.body && typeof req.body === 'object' ? { ...req.body } : {};
      payload.id = nextIdForStore(db, store);
      if (!Number.isFinite(Number(payload.createdAt))) payload.createdAt = now;
      payload.updatedAt = now;
      db[store].push(payload);
      registerAudit(db, req, 'create', store, payload.id, null);
      return payload;
    });
    broadcastEvent('store-changed', { store, action: 'create', id: created.id });
    res.status(201).json(created);
  } catch (error) {
    res.status(500).json({ error: 'Falha ao criar registro.' });
  }
});

app.put('/api/sync/store/:store/:id', async (req, res) => {
  const store = normalizeLegacyStoreName(req.params.store);
  const id = ensurePositiveInt(req.params.id);
  if (!store) {
    res.status(400).json({ error: 'Store invalida.' });
    return;
  }
  if (!id) {
    res.status(400).json({ error: 'ID invalido.' });
    return;
  }
  try {
    const now = nowTs();
    const updated = await withDbWrite((db) => {
      const index = db[store].findIndex((item) => toNumber(item.id) === id);
      if (index < 0) return null;
      const prev = db[store][index];
      const payload = req.body && typeof req.body === 'object' ? { ...req.body } : {};
      const merged = { ...prev, ...payload, id, updatedAt: now };
      if (!Number.isFinite(Number(merged.createdAt))) merged.createdAt = prev.createdAt || now;
      db[store][index] = merged;
      registerAudit(db, req, 'update', store, id, null);
      return merged;
    });
    if (!updated) {
      res.status(404).json({ error: 'Registro nao encontrado.' });
      return;
    }
    broadcastEvent('store-changed', { store, action: 'update', id });
    res.json(updated);
  } catch (error) {
    res.status(500).json({ error: 'Falha ao atualizar registro.' });
  }
});

app.delete('/api/sync/store/:store/:id', async (req, res) => {
  const store = normalizeLegacyStoreName(req.params.store);
  const id = ensurePositiveInt(req.params.id);
  if (!store) {
    res.status(400).json({ error: 'Store invalida.' });
    return;
  }
  if (!id) {
    res.status(400).json({ error: 'ID invalido.' });
    return;
  }
  try {
    const removed = await withDbWrite((db) => {
      const index = db[store].findIndex((item) => toNumber(item.id) === id);
      if (index < 0) return false;
      db[store].splice(index, 1);
      registerAudit(db, req, 'delete', store, id, null);
      return true;
    });
    if (!removed) {
      res.status(404).json({ error: 'Registro nao encontrado.' });
      return;
    }
    broadcastEvent('store-changed', { store, action: 'delete', id });
    res.status(204).send();
  } catch (error) {
    res.status(500).json({ error: 'Falha ao excluir registro.' });
  }
});

app.get('/api/sync/state', async (_req, res) => {
  const db = await readDb();
  res.json({
    entradas: db.entradas || [],
    saidas: db.saidas || [],
    pagamentos: db.pagamentos || [],
    estoque: db.estoque || [],
    perdasProducao: db.perdasProducao || [],
    metas: normalizeMetas(db.configuracoes?.metas, {}),
  });
});

app.post('/api/sync/import', async (req, res) => {
  const payload = req.body;
  if (!payload || typeof payload !== 'object') {
    res.status(400).json({ error: 'Payload invalido.' });
    return;
  }
  try {
    await withDbWrite((db) => {
      for (const store of LEGACY_SYNC_STORES) {
        const incoming = Array.isArray(payload[store]) ? payload[store] : [];
        db[store] = incoming.map((item) => (item && typeof item === 'object' ? { ...item } : {}));
      }
      db.configuracoes = db.configuracoes || {};
      db.configuracoes.metas = normalizeMetas(payload.metas, db.configuracoes.metas);
      registerAudit(db, req, 'import', 'sync', null, {
        entradas: db.entradas.length,
        saidas: db.saidas.length,
        pagamentos: db.pagamentos.length,
        estoque: db.estoque.length,
        perdasProducao: db.perdasProducao.length,
      });
      return true;
    });
    broadcastEvent('sync-import', { ok: true });
    res.json({ ok: true });
  } catch (error) {
    res.status(500).json({ error: 'Falha ao importar dados de sincronizacao.' });
  }
});

app.get('/api/pedidos', async (_req, res) => {
  const db = await readDb();
  const pedidos = db.pedidos.slice().sort((a, b) => (toNumber(b.updatedAt) - toNumber(a.updatedAt)));
  res.json(pedidos);
});

app.post('/api/pedidos', async (req, res) => {
  try {
    const now = nowTs();
    const created = await withDbWrite((db) => {
      const pedido = normalizePedidoPayload(req.body, now);
      pedido.id = nextId(db, 'pedidos');
      db.pedidos.push(pedido);
      registerAudit(db, req, 'create', 'pedido', pedido.id, { status: pedido.status || null });
      return pedido;
    });
    broadcastEvent('pedidos-changed', { action: 'create', id: created.id });
    res.status(201).json(created);
  } catch (error) {
    res.status(500).json({ error: 'Falha ao criar pedido.' });
  }
});

app.put('/api/pedidos/:id', async (req, res) => {
  const id = ensurePositiveInt(req.params.id);
  if (!id) {
    res.status(400).json({ error: 'ID invalido.' });
    return;
  }
  try {
    const updated = await withDbWrite((db) => {
      const index = db.pedidos.findIndex((p) => toNumber(p.id) === id);
      if (index < 0) {
        return null;
      }
      const now = nowTs();
      const merged = normalizePedidoPayload({ ...db.pedidos[index], ...req.body, id }, now);
      merged.id = id;
      merged.updatedAt = now;
      db.pedidos[index] = merged;
      registerAudit(db, req, 'update', 'pedido', id, { status: merged.status || null });
      return merged;
    });
    if (!updated) {
      res.status(404).json({ error: 'Pedido nao encontrado.' });
      return;
    }
    broadcastEvent('pedidos-changed', { action: 'update', id });
    res.json(updated);
  } catch (error) {
    res.status(500).json({ error: 'Falha ao atualizar pedido.' });
  }
});

app.delete('/api/pedidos/:id', async (req, res) => {
  const id = ensurePositiveInt(req.params.id);
  if (!id) {
    res.status(400).json({ error: 'ID invalido.' });
    return;
  }
  try {
    const removed = await withDbWrite((db) => {
      const index = db.pedidos.findIndex((p) => toNumber(p.id) === id);
      if (index < 0) return false;
      db.pedidos.splice(index, 1);
      registerAudit(db, req, 'delete', 'pedido', id, null);
      return true;
    });
    if (!removed) {
      res.status(404).json({ error: 'Pedido nao encontrado.' });
      return;
    }
    broadcastEvent('pedidos-changed', { action: 'delete', id });
    res.status(204).send();
  } catch (error) {
    res.status(500).json({ error: 'Falha ao excluir pedido.' });
  }
});

app.get('/api/erp/clientes', async (req, res) => {
  const q = normalizeText(req.query.q).toLowerCase();
  const page = parsePage(req.query.page, 1);
  const limit = Math.min(parsePage(req.query.limit, 50), 200);
  const db = await readDb();
  const filtered = db.clientes.filter((c) => {
    if (!q) return true;
    const hay = `${normalizeText(c.nome)} ${normalizeText(c.documento)} ${normalizeText(c.email)} ${normalizeText(c.telefone)}`.toLowerCase();
    return hay.includes(q);
  });
  const start = (page - 1) * limit;
  const items = filtered.slice(start, start + limit);
  res.json({
    items,
    page,
    limit,
    total: filtered.length,
  });
});

app.post('/api/erp/clientes', async (req, res) => {
  const nome = normalizeText(req.body?.nome);
  if (!nome) {
    res.status(400).json({ error: 'Campo nome e obrigatorio.' });
    return;
  }
  try {
    const created = await withDbWrite((db) => {
      const now = nowTs();
      const cliente = {
        id: nextId(db, 'clientes'),
        nome,
        tipo: normalizeText(req.body?.tipo || 'PF'),
        documento: normalizeText(req.body?.documento),
        telefone: normalizeText(req.body?.telefone),
        email: normalizeText(req.body?.email),
        endereco: normalizeText(req.body?.endereco),
        limiteCredito: moneyRound(req.body?.limiteCredito),
        status: normalizeText(req.body?.status || 'ativo'),
        createdAt: now,
        updatedAt: now,
      };
      db.clientes.push(cliente);
      registerAudit(db, req, 'create', 'cliente', cliente.id, { nome: cliente.nome });
      return cliente;
    });
    res.status(201).json(created);
  } catch (error) {
    res.status(500).json({ error: 'Falha ao criar cliente.' });
  }
});

app.put('/api/erp/clientes/:id', async (req, res) => {
  const id = ensurePositiveInt(req.params.id);
  if (!id) {
    res.status(400).json({ error: 'ID invalido.' });
    return;
  }
  try {
    const updated = await withDbWrite((db) => {
      const index = db.clientes.findIndex((c) => toNumber(c.id) === id);
      if (index < 0) return null;
      const prev = db.clientes[index];
      const next = {
        ...prev,
        ...req.body,
        id,
        nome: normalizeText(req.body?.nome || prev.nome),
        updatedAt: nowTs(),
      };
      db.clientes[index] = next;
      registerAudit(db, req, 'update', 'cliente', id, { nome: next.nome });
      return next;
    });
    if (!updated) {
      res.status(404).json({ error: 'Cliente nao encontrado.' });
      return;
    }
    res.json(updated);
  } catch (error) {
    res.status(500).json({ error: 'Falha ao atualizar cliente.' });
  }
});

app.delete('/api/erp/clientes/:id', async (req, res) => {
  const id = ensurePositiveInt(req.params.id);
  if (!id) {
    res.status(400).json({ error: 'ID invalido.' });
    return;
  }
  try {
    const removed = await withDbWrite((db) => {
      const index = db.clientes.findIndex((c) => toNumber(c.id) === id);
      if (index < 0) return false;
      db.clientes.splice(index, 1);
      registerAudit(db, req, 'delete', 'cliente', id, null);
      return true;
    });
    if (!removed) {
      res.status(404).json({ error: 'Cliente nao encontrado.' });
      return;
    }
    res.status(204).send();
  } catch (error) {
    res.status(500).json({ error: 'Falha ao excluir cliente.' });
  }
});

app.get('/api/erp/produtos', async (req, res) => {
  const q = normalizeText(req.query.q).toLowerCase();
  const status = normalizeText(req.query.status).toLowerCase();
  const db = await readDb();
  const items = db.produtos.filter((p) => {
    const statusOk = !status || normalizeText(p.status).toLowerCase() === status;
    if (!statusOk) return false;
    if (!q) return true;
    const hay = `${normalizeText(p.nome)} ${normalizeText(p.sku)} ${normalizeText(p.categoria)}`.toLowerCase();
    return hay.includes(q);
  });
  res.json(items);
});

app.post('/api/erp/produtos', async (req, res) => {
  const nome = normalizeText(req.body?.nome);
  if (!nome) {
    res.status(400).json({ error: 'Campo nome e obrigatorio.' });
    return;
  }
  try {
    const created = await withDbWrite((db) => {
      const now = nowTs();
      const produto = {
        id: nextId(db, 'produtos'),
        nome,
        sku: normalizeText(req.body?.sku || `SKU-${now}`),
        categoria: normalizeText(req.body?.categoria || 'geral'),
        unidade: normalizeText(req.body?.unidade || 'un'),
        preco: moneyRound(req.body?.preco),
        custo: moneyRound(req.body?.custo),
        estoqueAtual: Math.max(0, Math.floor(toNumber(req.body?.estoqueAtual, 0))),
        estoqueMinimo: Math.max(0, Math.floor(toNumber(req.body?.estoqueMinimo, 0))),
        status: normalizeText(req.body?.status || 'ativo'),
        createdAt: now,
        updatedAt: now,
      };
      db.produtos.push(produto);
      registerAudit(db, req, 'create', 'produto', produto.id, { nome: produto.nome, sku: produto.sku });
      return produto;
    });
    res.status(201).json(created);
  } catch (error) {
    res.status(500).json({ error: 'Falha ao criar produto.' });
  }
});

app.put('/api/erp/produtos/:id', async (req, res) => {
  const id = ensurePositiveInt(req.params.id);
  if (!id) {
    res.status(400).json({ error: 'ID invalido.' });
    return;
  }
  try {
    const updated = await withDbWrite((db) => {
      const index = db.produtos.findIndex((p) => toNumber(p.id) === id);
      if (index < 0) return null;
      const prev = db.produtos[index];
      const next = {
        ...prev,
        ...req.body,
        id,
        nome: normalizeText(req.body?.nome || prev.nome),
        sku: normalizeText(req.body?.sku || prev.sku),
        categoria: normalizeText(req.body?.categoria || prev.categoria),
        unidade: normalizeText(req.body?.unidade || prev.unidade),
        preco: moneyRound(req.body?.preco ?? prev.preco),
        custo: moneyRound(req.body?.custo ?? prev.custo),
        estoqueAtual: Math.max(0, Math.floor(toNumber(req.body?.estoqueAtual, prev.estoqueAtual))),
        estoqueMinimo: Math.max(0, Math.floor(toNumber(req.body?.estoqueMinimo, prev.estoqueMinimo))),
        updatedAt: nowTs(),
      };
      db.produtos[index] = next;
      registerAudit(db, req, 'update', 'produto', id, { nome: next.nome, sku: next.sku });
      return next;
    });
    if (!updated) {
      res.status(404).json({ error: 'Produto nao encontrado.' });
      return;
    }
    res.json(updated);
  } catch (error) {
    res.status(500).json({ error: 'Falha ao atualizar produto.' });
  }
});

app.patch('/api/erp/produtos/:id/estoque', async (req, res) => {
  const id = ensurePositiveInt(req.params.id);
  const tipo = normalizeText(req.body?.tipo || 'ajuste').toLowerCase();
  const quantidade = Math.max(0, Math.floor(toNumber(req.body?.quantidade, 0)));
  if (!id) {
    res.status(400).json({ error: 'ID invalido.' });
    return;
  }
  if (!['entrada', 'saida', 'ajuste'].includes(tipo)) {
    res.status(400).json({ error: 'Tipo de movimento invalido. Use entrada, saida ou ajuste.' });
    return;
  }
  try {
    const updated = await withDbWrite((db) => {
      const index = db.produtos.findIndex((p) => toNumber(p.id) === id);
      if (index < 0) return null;
      const produto = db.produtos[index];
      let estoqueAtual = Math.max(0, Math.floor(toNumber(produto.estoqueAtual, 0)));
      if (tipo === 'entrada') estoqueAtual += quantidade;
      if (tipo === 'saida') estoqueAtual = Math.max(0, estoqueAtual - quantidade);
      if (tipo === 'ajuste') estoqueAtual = quantidade;
      produto.estoqueAtual = estoqueAtual;
      produto.updatedAt = nowTs();
      db.produtos[index] = produto;

      const mov = {
        id: nextId(db, 'estoqueMovimentos'),
        produtoId: id,
        tipo,
        quantidade,
        saldoFinal: estoqueAtual,
        motivo: normalizeText(req.body?.motivo),
        createdAt: nowTs(),
      };
      db.estoqueMovimentos.push(mov);
      registerAudit(db, req, 'stock_adjust', 'produto', id, { tipo, quantidade, saldoFinal: estoqueAtual });
      return { produto, movimento: mov };
    });
    if (!updated) {
      res.status(404).json({ error: 'Produto nao encontrado.' });
      return;
    }
    res.json(updated);
  } catch (error) {
    res.status(500).json({ error: 'Falha ao movimentar estoque.' });
  }
});

app.get('/api/erp/financeiro/lancamentos', async (req, res) => {
  const tipo = normalizeText(req.query.tipo).toLowerCase();
  const status = normalizeText(req.query.status).toLowerCase();
  const db = await readDb();
  const items = db.financeiroLancamentos.filter((l) => {
    const tipoOk = !tipo || normalizeText(l.tipo).toLowerCase() === tipo;
    const statusOk = !status || normalizeText(l.status).toLowerCase() === status;
    return tipoOk && statusOk;
  }).sort((a, b) => toNumber(b.updatedAt) - toNumber(a.updatedAt));
  res.json(items);
});

app.post('/api/erp/financeiro/lancamentos', async (req, res) => {
  const tipo = normalizeText(req.body?.tipo).toLowerCase();
  const valor = moneyRound(req.body?.valor);
  if (!['receita', 'despesa'].includes(tipo)) {
    res.status(400).json({ error: 'Campo tipo deve ser receita ou despesa.' });
    return;
  }
  if (valor <= 0) {
    res.status(400).json({ error: 'Campo valor deve ser maior que zero.' });
    return;
  }
  try {
    const created = await withDbWrite((db) => {
      const now = nowTs();
      const lanc = {
        id: nextId(db, 'lancamentos'),
        tipo,
        descricao: normalizeText(req.body?.descricao || 'Sem descricao'),
        categoria: normalizeText(req.body?.categoria || 'geral'),
        centroCusto: normalizeText(req.body?.centroCusto || ''),
        origem: normalizeText(req.body?.origem || 'manual'),
        dataCompetencia: normalizeText(req.body?.dataCompetencia || isoDay(now)),
        status: normalizeText(req.body?.status || 'aberto'),
        valor,
        createdAt: now,
        updatedAt: now,
      };
      db.financeiroLancamentos.push(lanc);
      registerAudit(db, req, 'create', 'lancamento', lanc.id, { tipo: lanc.tipo, valor: lanc.valor });
      return lanc;
    });
    res.status(201).json(created);
  } catch (error) {
    res.status(500).json({ error: 'Falha ao criar lancamento.' });
  }
});

app.put('/api/erp/financeiro/lancamentos/:id', async (req, res) => {
  const id = ensurePositiveInt(req.params.id);
  if (!id) {
    res.status(400).json({ error: 'ID invalido.' });
    return;
  }
  try {
    const updated = await withDbWrite((db) => {
      const index = db.financeiroLancamentos.findIndex((l) => toNumber(l.id) === id);
      if (index < 0) return null;
      const prev = db.financeiroLancamentos[index];
      const next = {
        ...prev,
        ...req.body,
        id,
        tipo: normalizeText(req.body?.tipo || prev.tipo).toLowerCase(),
        descricao: normalizeText(req.body?.descricao || prev.descricao),
        categoria: normalizeText(req.body?.categoria || prev.categoria),
        centroCusto: normalizeText(req.body?.centroCusto || prev.centroCusto),
        origem: normalizeText(req.body?.origem || prev.origem),
        dataCompetencia: normalizeText(req.body?.dataCompetencia || prev.dataCompetencia),
        status: normalizeText(req.body?.status || prev.status),
        valor: moneyRound(req.body?.valor ?? prev.valor),
        updatedAt: nowTs(),
      };
      db.financeiroLancamentos[index] = next;
      registerAudit(db, req, 'update', 'lancamento', id, { tipo: next.tipo, valor: next.valor });
      return next;
    });
    if (!updated) {
      res.status(404).json({ error: 'Lancamento nao encontrado.' });
      return;
    }
    res.json(updated);
  } catch (error) {
    res.status(500).json({ error: 'Falha ao atualizar lancamento.' });
  }
});

app.delete('/api/erp/financeiro/lancamentos/:id', async (req, res) => {
  const id = ensurePositiveInt(req.params.id);
  if (!id) {
    res.status(400).json({ error: 'ID invalido.' });
    return;
  }
  try {
    const removed = await withDbWrite((db) => {
      const index = db.financeiroLancamentos.findIndex((l) => toNumber(l.id) === id);
      if (index < 0) return false;
      db.financeiroLancamentos.splice(index, 1);
      registerAudit(db, req, 'delete', 'lancamento', id, null);
      return true;
    });
    if (!removed) {
      res.status(404).json({ error: 'Lancamento nao encontrado.' });
      return;
    }
    res.status(204).send();
  } catch (error) {
    res.status(500).json({ error: 'Falha ao excluir lancamento.' });
  }
});

app.get('/api/erp/financeiro/dre', async (req, res) => {
  const year = parsePage(req.query.year, new Date().getFullYear());
  const db = await readDb();
  const months = Array.from({ length: 12 }, (_, idx) => ({
    month: idx + 1,
    receita: 0,
    despesa: 0,
    resultado: 0,
  }));
  for (const item of db.financeiroLancamentos) {
    const d = normalizeText(item.dataCompetencia);
    if (!d) continue;
    const y = Number(d.slice(0, 4));
    const m = Number(d.slice(5, 7));
    if (y !== year || m < 1 || m > 12) continue;
    if (normalizeText(item.tipo).toLowerCase() === 'receita') months[m - 1].receita += toNumber(item.valor);
    if (normalizeText(item.tipo).toLowerCase() === 'despesa') months[m - 1].despesa += toNumber(item.valor);
  }
  months.forEach((m) => {
    m.receita = moneyRound(m.receita);
    m.despesa = moneyRound(m.despesa);
    m.resultado = moneyRound(m.receita - m.despesa);
  });
  const anual = months.reduce((acc, m) => {
    acc.receita += m.receita;
    acc.despesa += m.despesa;
    acc.resultado += m.resultado;
    return acc;
  }, { receita: 0, despesa: 0, resultado: 0 });
  anual.receita = moneyRound(anual.receita);
  anual.despesa = moneyRound(anual.despesa);
  anual.resultado = moneyRound(anual.resultado);
  res.json({ year, months, anual });
});

app.get('/api/erp/dashboard', async (req, res) => {
  const now = new Date();
  const month = parsePage(req.query.month, now.getMonth() + 1);
  const year = parsePage(req.query.year, now.getFullYear());
  const todayIso = isoDay();
  const db = await readDb();

  const pedidosMes = db.pedidos.filter((p) => isMonthMatch(p.dataPedido, year, month));
  const pedidosHoje = db.pedidos.filter((p) => normalizeText(p.dataPedido) === todayIso);
  const receitaPedidosMes = pedidosMes.reduce((sum, p) => sum + toNumber(p.total), 0);

  let receitasMes = 0;
  let despesasMes = 0;
  let contasReceberAbertas = 0;
  let contasPagarAbertas = 0;

  for (const l of db.financeiroLancamentos) {
    if (!isMonthMatch(l.dataCompetencia, year, month)) continue;
    const tipo = normalizeText(l.tipo).toLowerCase();
    const status = normalizeText(l.status).toLowerCase();
    const valor = toNumber(l.valor);
    if (tipo === 'receita') receitasMes += valor;
    if (tipo === 'despesa') despesasMes += valor;
    if (tipo === 'receita' && status !== 'pago') contasReceberAbertas += valor;
    if (tipo === 'despesa' && status !== 'pago') contasPagarAbertas += valor;
  }

  const produtosAbaixoEstoque = db.produtos.filter((p) => toNumber(p.estoqueAtual) <= toNumber(p.estoqueMinimo)).length;
  const ticketMedio = pedidosMes.length ? receitaPedidosMes / pedidosMes.length : 0;

  res.json({
    period: { year, month },
    pedidos: {
      totalMes: pedidosMes.length,
      totalHoje: pedidosHoje.length,
      receitaMes: moneyRound(receitaPedidosMes),
      ticketMedio: moneyRound(ticketMedio),
    },
    financeiro: {
      receitasMes: moneyRound(receitasMes),
      despesasMes: moneyRound(despesasMes),
      resultadoMes: moneyRound(receitasMes - despesasMes),
      contasReceberAbertas: moneyRound(contasReceberAbertas),
      contasPagarAbertas: moneyRound(contasPagarAbertas),
    },
    estoque: {
      produtosCadastrados: db.produtos.length,
      abaixoDoMinimo: produtosAbaixoEstoque,
    },
  });
});

app.get('/api/erp/auditoria', async (req, res) => {
  const limit = Math.min(parsePage(req.query.limit, 100), 1000);
  const db = await readDb();
  const items = db.auditLogs.slice().sort((a, b) => toNumber(b.createdAt) - toNumber(a.createdAt)).slice(0, limit);
  res.json(items);
});

app.get('/api/erp/admin/export', async (_req, res) => {
  const db = await readDb();
  res.json(db);
});

app.post('/api/erp/admin/import', async (req, res) => {
  const payload = req.body;
  if (!payload || typeof payload !== 'object') {
    res.status(400).json({ error: 'Payload invalido.' });
    return;
  }
  try {
    await withDbWrite((db) => {
      const merged = mergeWithDefaultDb(payload);
      Object.keys(db).forEach((k) => delete db[k]);
      Object.assign(db, merged);
      registerAudit(db, req, 'import', 'admin', null, { source: 'manual' });
      return true;
    });
    res.json({ ok: true });
  } catch (error) {
    res.status(500).json({ error: 'Falha ao importar base.' });
  }
});

app.get('/', async (_req, res) => {
  const htmlFile = await resolveMainHtml();
  if (!htmlFile) {
    res.status(404).send('Arquivo HTML principal nao encontrado.');
    return;
  }
  res.sendFile(htmlFile);
});

app.use((err, req, res, _next) => {
  console.error(`[${req.requestId}]`, err);
  res.status(500).json({ error: 'Erro interno no servidor.' });
});

app.listen(PORT, async () => {
  await ensureDbFile();
  const htmlFile = await resolveMainHtml();
  const htmlName = htmlFile ? path.basename(htmlFile) : 'nao encontrado';
  console.log(`ERP server online na porta ${PORT}`);
  console.log(`Arquivo principal: ${htmlName}`);
  console.log(`Token de escrita: ${ERP_API_TOKEN ? 'habilitado' : 'desabilitado'}`);
});
