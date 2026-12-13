'use strict';
/*
 * نظام حجز الدور — Queue / Ticket System
 * Default: Node.js built-in modules only (SQLite), zero dependencies.
 * If DATABASE_URL is set, PostgreSQL is used instead via the `pg` package
 * (needed on hosts with an ephemeral filesystem, e.g. Render free tier).
 * Run:  node server.js        (PORT env optional, default 3000)
 */
const http = require('http');
const fs = require('fs');
const path = require('path');
const crypto = require('crypto');
const zlib = require('zlib');

const PORT = process.env.PORT || 3000;
const TZ = process.env.APP_TIMEZONE || 'Africa/Cairo';
const DATA_DIR = path.join(__dirname, 'data');
const DATABASE_URL = process.env.DATABASE_URL || '';
const USE_PG = !!DATABASE_URL;

// ---------- session secret (env, else file in data/, else ephemeral) ----------
let SECRET = process.env.SESSION_SECRET;
if (!SECRET) {
  try {
    fs.mkdirSync(DATA_DIR, { recursive: true });
    const secretPath = path.join(DATA_DIR, 'secret.txt');
    if (fs.existsSync(secretPath)) {
      SECRET = fs.readFileSync(secretPath, 'utf8').trim();
    } else {
      SECRET = crypto.randomBytes(32).toString('hex');
      fs.writeFileSync(secretPath, SECRET, { mode: 0o600 });
    }
    if (USE_PG) {
      console.warn('WARNING: SESSION_SECRET is not set; on hosts with an ephemeral ' +
        'filesystem, logins will reset whenever the service restarts.');
    }
  } catch (e) {
    SECRET = crypto.randomBytes(32).toString('hex');
    console.warn('WARNING: SESSION_SECRET not set and data/ is not writable; ' +
      'sessions will reset on restart.');
  }
}

// ---------- database adapter ----------
// One SQL dialect is written in the app (SQLite-flavoured, `?` placeholders).
// The adapter translates it for PostgreSQL when DATABASE_URL is set.
let sqliteDb = null;
let pgPool = null;

function pgSslConfig(url) {
  if (/sslmode=disable/i.test(url)) return false;
  let host = '';
  try { host = new URL(url).hostname; } catch (e) { /* keep empty */ }
  // Render external URLs (*.render.com) require SSL; the internal
  // connection string from a blueprint does not support it.
  if (/sslmode=(require|verify-ca|verify-full|prefer)/i.test(url) ||
      host.endsWith('.render.com')) {
    return { rejectUnauthorized: false };
  }
  return undefined;
}

if (USE_PG) {
  let pg;
  try {
    pg = require('pg');
  } catch (e) {
    console.error('DATABASE_URL is set but the "pg" package is not installed. Run: npm install');
    process.exit(1);
  }
  // COUNT(*) and BIGINT arrive as strings by default; make them numbers.
  pg.types.setTypeParser(20, (v) => parseInt(v, 10));
  pgPool = new pg.Pool({
    connectionString: DATABASE_URL,
    ssl: pgSslConfig(DATABASE_URL),
    max: 5,
    idleTimeoutMillis: 30000,
    connectionTimeoutMillis: 10000,
  });
  // Idle clients can be dropped by the host; never crash because of it.
  pgPool.on('error', (err) => console.error('PostgreSQL pool error:', err.message));
} else {
  const { DatabaseSync } = require('node:sqlite');
  fs.mkdirSync(DATA_DIR, { recursive: true });
  sqliteDb = new DatabaseSync(path.join(DATA_DIR, 'queue.db'));
  sqliteDb.exec('PRAGMA journal_mode = WAL; PRAGMA foreign_keys = ON;');
}

// Translate app SQL to PostgreSQL:
//   col = ? COLLATE NOCASE   ->   LOWER(col) = LOWER($n)
//   ? placeholders           ->   $1, $2, ...  (skipping quoted literals)
function translateSql(sql) {
  const s = sql.replace(/([A-Za-z_][\w.]*)\s*=\s*\?\s+COLLATE\s+NOCASE/gi,
    'LOWER($1) = LOWER(?)');
  let out = '';
  let n = 0;
  let inStr = false;
  for (let i = 0; i < s.length; i++) {
    const ch = s[i];
    if (inStr) {
      out += ch;
      if (ch === "'") {
        if (s[i + 1] === "'") { out += s[i + 1]; i++; } else { inStr = false; }
      }
    } else if (ch === "'") {
      inStr = true;
      out += ch;
    } else if (ch === '?') {
      n++;
      out += '$' + n;
    } else {
      out += ch;
    }
  }
  return out;
}

function cleanParams(params) {
  return params.map((v) =>
    (v === undefined || (typeof v === 'number' && Number.isNaN(v))) ? null : v);
}

async function dbAll(sql, ...params) {
  params = cleanParams(params);
  if (USE_PG) return (await pgPool.query(translateSql(sql), params)).rows;
  return sqliteDb.prepare(sql).all(...params);
}
async function dbGet(sql, ...params) {
  const rows = await dbAll(sql, ...params);
  return rows[0];
}
async function dbRun(sql, ...params) {
  params = cleanParams(params);
  if (USE_PG) {
    const res = await pgPool.query(translateSql(sql), params);
    return { changes: res.rowCount };
  }
  const info = sqliteDb.prepare(sql).run(...params);
  return { changes: Number(info.changes) };
}
// INSERT into a table with an `id` column; returns the new id.
async function dbInsert(sql, ...params) {
  params = cleanParams(params);
  if (USE_PG) {
    const res = await pgPool.query(translateSql(sql + ' RETURNING id'), params);
    return res.rows[0].id;
  }
  const info = sqliteDb.prepare(sql).run(...params);
  return Number(info.lastInsertRowid);
}
// Multi-statement SQL without parameters (DDL, bulk deletes).
async function dbExec(sql) {
  if (USE_PG) { await pgPool.query(sql); return; }
  sqliteDb.exec(sql);
}
function txApi(client) {
  return {
    get: async (sql, ...p) => USE_PG
      ? (await client.query(translateSql(sql), cleanParams(p))).rows[0]
      : sqliteDb.prepare(sql).get(...cleanParams(p)),
    all: async (sql, ...p) => USE_PG
      ? (await client.query(translateSql(sql), cleanParams(p))).rows
      : sqliteDb.prepare(sql).all(...cleanParams(p)),
    run: async (sql, ...p) => {
      if (USE_PG) {
        const res = await client.query(translateSql(sql), cleanParams(p));
        return { changes: res.rowCount };
      }
      const info = sqliteDb.prepare(sql).run(...cleanParams(p));
      return { changes: Number(info.changes) };
    },
  };
}
async function dbTx(fn) {
  if (!USE_PG) {
    sqliteDb.exec('BEGIN');
    try {
      const r = await fn(txApi(null));
      sqliteDb.exec('COMMIT');
      return r;
    } catch (e) {
      sqliteDb.exec('ROLLBACK');
      throw e;
    }
  }
  const client = await pgPool.connect();
  try {
    await client.query('BEGIN');
    const r = await fn(txApi(client));
    await client.query('COMMIT');
    return r;
  } catch (e) {
    await client.query('ROLLBACK').catch(() => {});
    throw e;
  } finally {
    client.release();
  }
}

// Serializes critical sections (ticket/appointment number allocation,
// call-next) within this single process, on both database backends.
let lockChain = Promise.resolve();
function withLock(fn) {
  const run = lockChain.then(fn, fn);
  lockChain = run.then(() => {}, () => {});
  return run;
}

// ---------- schema ----------
const SQLITE_SCHEMA = `
CREATE TABLE IF NOT EXISTS settings (
  key TEXT PRIMARY KEY,
  value TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS admins (
  id INTEGER PRIMARY KEY AUTOINCREMENT,
  username TEXT NOT NULL UNIQUE,
  password_hash TEXT NOT NULL,
  salt TEXT NOT NULL,
  created_at TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS employees (
  id INTEGER PRIMARY KEY AUTOINCREMENT,
  name TEXT NOT NULL,
  username TEXT NOT NULL UNIQUE COLLATE NOCASE,
  password_hash TEXT NOT NULL,
  salt TEXT NOT NULL,
  branch_id INTEGER REFERENCES branches(id) ON DELETE SET NULL,
  all_branches INTEGER NOT NULL DEFAULT 0,
  active INTEGER NOT NULL DEFAULT 1,
  session_version INTEGER NOT NULL DEFAULT 1,
  created_at TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS branches (
  id INTEGER PRIMARY KEY AUTOINCREMENT,
  name_ar TEXT NOT NULL,
  name_en TEXT NOT NULL DEFAULT '',
  is_open INTEGER NOT NULL DEFAULT 1,
  sort_order INTEGER NOT NULL DEFAULT 0,
  created_at TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS branch_hours (
  branch_id INTEGER NOT NULL REFERENCES branches(id) ON DELETE CASCADE,
  weekday INTEGER NOT NULL,
  open_time TEXT NOT NULL DEFAULT '09:00',
  close_time TEXT NOT NULL DEFAULT '23:59',
  is_closed INTEGER NOT NULL DEFAULT 0,
  PRIMARY KEY (branch_id, weekday)
);
CREATE TABLE IF NOT EXISTS services (
  id INTEGER PRIMARY KEY AUTOINCREMENT,
  name_ar TEXT NOT NULL,
  name_en TEXT NOT NULL DEFAULT '',
  sort_order INTEGER NOT NULL DEFAULT 0,
  active INTEGER NOT NULL DEFAULT 1
);
CREATE TABLE IF NOT EXISTS tickets (
  id INTEGER PRIMARY KEY AUTOINCREMENT,
  branch_id INTEGER NOT NULL REFERENCES branches(id) ON DELETE CASCADE,
  service_id INTEGER REFERENCES services(id) ON DELETE SET NULL,
  service_name_ar TEXT NOT NULL DEFAULT '',
  service_name_en TEXT NOT NULL DEFAULT '',
  mobile TEXT NOT NULL,
  number INTEGER NOT NULL,
  token TEXT NOT NULL UNIQUE,
  status TEXT NOT NULL DEFAULT 'waiting',
  day TEXT NOT NULL,
  created_at TEXT NOT NULL,
  called_at TEXT,
  finished_at TEXT,
  served_by TEXT,
  served_by_employee_id INTEGER,
  customer_name TEXT,
  source TEXT NOT NULL DEFAULT 'self',
  added_by TEXT,
  added_by_employee_id INTEGER
);
CREATE INDEX IF NOT EXISTS idx_tickets_branch_day ON tickets(branch_id, day, status);
CREATE INDEX IF NOT EXISTS idx_tickets_mobile ON tickets(mobile, branch_id, day, status);
CREATE TABLE IF NOT EXISTS appointments (
  id INTEGER PRIMARY KEY AUTOINCREMENT,
  branch_id INTEGER NOT NULL REFERENCES branches(id) ON DELETE CASCADE,
  service_id INTEGER REFERENCES services(id) ON DELETE SET NULL,
  service_name_ar TEXT NOT NULL DEFAULT '',
  service_name_en TEXT NOT NULL DEFAULT '',
  mobile TEXT NOT NULL,
  date TEXT NOT NULL,
  time TEXT NOT NULL,
  number INTEGER NOT NULL,
  token TEXT NOT NULL UNIQUE,
  status TEXT NOT NULL DEFAULT 'booked',
  ticket_id INTEGER REFERENCES tickets(id) ON DELETE SET NULL,
  created_at TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_appt_branch_date ON appointments(branch_id, date, status);
CREATE INDEX IF NOT EXISTS idx_appt_mobile ON appointments(mobile, status, date);
CREATE TABLE IF NOT EXISTS login_attempts (
  ip TEXT PRIMARY KEY,
  fails INTEGER NOT NULL DEFAULT 0,
  locked_until INTEGER NOT NULL DEFAULT 0
);
`;

// Same schema for PostgreSQL: identity columns, BIGINT for epoch-ms
// lock timestamps, tables ordered so foreign keys resolve, and
// case-insensitive username uniqueness via LOWER() indexes.
const PG_SCHEMA = `
CREATE TABLE IF NOT EXISTS settings (
  key TEXT PRIMARY KEY,
  value TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS branches (
  id INTEGER GENERATED BY DEFAULT AS IDENTITY PRIMARY KEY,
  name_ar TEXT NOT NULL,
  name_en TEXT NOT NULL DEFAULT '',
  is_open INTEGER NOT NULL DEFAULT 1,
  sort_order INTEGER NOT NULL DEFAULT 0,
  created_at TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS branch_hours (
  branch_id INTEGER NOT NULL REFERENCES branches(id) ON DELETE CASCADE,
  weekday INTEGER NOT NULL,
  open_time TEXT NOT NULL DEFAULT '09:00',
  close_time TEXT NOT NULL DEFAULT '23:59',
  is_closed INTEGER NOT NULL DEFAULT 0,
  PRIMARY KEY (branch_id, weekday)
);
CREATE TABLE IF NOT EXISTS services (
  id INTEGER GENERATED BY DEFAULT AS IDENTITY PRIMARY KEY,
  name_ar TEXT NOT NULL,
  name_en TEXT NOT NULL DEFAULT '',
  sort_order INTEGER NOT NULL DEFAULT 0,
  active INTEGER NOT NULL DEFAULT 1
);
CREATE TABLE IF NOT EXISTS admins (
  id INTEGER GENERATED BY DEFAULT AS IDENTITY PRIMARY KEY,
  username TEXT NOT NULL UNIQUE,
  password_hash TEXT NOT NULL,
  salt TEXT NOT NULL,
  created_at TEXT NOT NULL
);
CREATE UNIQUE INDEX IF NOT EXISTS idx_admins_username_lower ON admins (LOWER(username));
CREATE TABLE IF NOT EXISTS employees (
  id INTEGER GENERATED BY DEFAULT AS IDENTITY PRIMARY KEY,
  name TEXT NOT NULL,
  username TEXT NOT NULL UNIQUE,
  password_hash TEXT NOT NULL,
  salt TEXT NOT NULL,
  branch_id INTEGER REFERENCES branches(id) ON DELETE SET NULL,
  all_branches INTEGER NOT NULL DEFAULT 0,
  active INTEGER NOT NULL DEFAULT 1,
  session_version INTEGER NOT NULL DEFAULT 1,
  created_at TEXT NOT NULL
);
CREATE UNIQUE INDEX IF NOT EXISTS idx_employees_username_lower ON employees (LOWER(username));
CREATE TABLE IF NOT EXISTS tickets (
  id INTEGER GENERATED BY DEFAULT AS IDENTITY PRIMARY KEY,
  branch_id INTEGER NOT NULL REFERENCES branches(id) ON DELETE CASCADE,
  service_id INTEGER REFERENCES services(id) ON DELETE SET NULL,
  service_name_ar TEXT NOT NULL DEFAULT '',
  service_name_en TEXT NOT NULL DEFAULT '',
  mobile TEXT NOT NULL,
  number INTEGER NOT NULL,
  token TEXT NOT NULL UNIQUE,
  status TEXT NOT NULL DEFAULT 'waiting',
  day TEXT NOT NULL,
  created_at TEXT NOT NULL,
  called_at TEXT,
  finished_at TEXT,
  served_by TEXT,
  served_by_employee_id INTEGER,
  customer_name TEXT,
  source TEXT NOT NULL DEFAULT 'self',
  added_by TEXT,
  added_by_employee_id INTEGER
);
CREATE INDEX IF NOT EXISTS idx_tickets_branch_day ON tickets(branch_id, day, status);
CREATE INDEX IF NOT EXISTS idx_tickets_mobile ON tickets(mobile, branch_id, day, status);
CREATE TABLE IF NOT EXISTS appointments (
  id INTEGER GENERATED BY DEFAULT AS IDENTITY PRIMARY KEY,
  branch_id INTEGER NOT NULL REFERENCES branches(id) ON DELETE CASCADE,
  service_id INTEGER REFERENCES services(id) ON DELETE SET NULL,
  service_name_ar TEXT NOT NULL DEFAULT '',
  service_name_en TEXT NOT NULL DEFAULT '',
  mobile TEXT NOT NULL,
  date TEXT NOT NULL,
  time TEXT NOT NULL,
  number INTEGER NOT NULL,
  token TEXT NOT NULL UNIQUE,
  status TEXT NOT NULL DEFAULT 'booked',
  ticket_id INTEGER REFERENCES tickets(id) ON DELETE SET NULL,
  created_at TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_appt_branch_date ON appointments(branch_id, date, status);
CREATE INDEX IF NOT EXISTS idx_appt_mobile ON appointments(mobile, status, date);
CREATE TABLE IF NOT EXISTS login_attempts (
  ip TEXT PRIMARY KEY,
  fails INTEGER NOT NULL DEFAULT 0,
  locked_until BIGINT NOT NULL DEFAULT 0
);
`;

// ---------- seed (first run only) ----------
async function seedIfEmpty() {
  const branchCount = (await dbGet('SELECT COUNT(*) AS c FROM branches')).c;
  if (branchCount === 0) {
    const now = new Date().toISOString();
    const branchId = await dbInsert(
      'INSERT INTO branches (name_ar, name_en, is_open, sort_order, created_at) VALUES (?, ?, 1, 1, ?)',
      'الشروق', 'El Shorouk', now);
    for (let d = 0; d < 7; d++) {
      await dbRun(
        'INSERT INTO branch_hours (branch_id, weekday, open_time, close_time, is_closed) VALUES (?, ?, ?, ?, 0)',
        branchId, d, '09:00', '23:59');
    }
  }
  const serviceCount = (await dbGet('SELECT COUNT(*) AS c FROM services')).c;
  if (serviceCount === 0) {
    const services = [
      ['تصميم', 'Design'],
      ['تصوير ورق', 'Paper Photocopying'],
      ['خدمة عامة', 'General Service'],
      ['سكان وطباعة خرائط ولوحات', 'Scanning, Map & Board Printing'],
      ['طباعة ورق A3 وA4 وA5', 'A3 / A4 / A5 Paper Printing'],
    ];
    for (let i = 0; i < services.length; i++) {
      await dbRun('INSERT INTO services (name_ar, name_en, sort_order) VALUES (?, ?, ?)',
        services[i][0], services[i][1], i + 1);
    }
  }
  const defaults = {
    brand_ar: 'برناسوس',
    brand_en: 'Bernasos',
    tagline_ar: 'انتظار أوضح. خدمة أسهل.',
    tagline_en: 'Clearer waiting. Easier service.',
  };
  for (const [k, v] of Object.entries(defaults)) {
    await dbRun('INSERT INTO settings (key, value) VALUES (?, ?) ON CONFLICT(key) DO NOTHING', k, v);
  }
}

// ---------- settings (cached in memory, persisted on change) ----------
const settingsCache = new Map();
async function loadSettings() {
  settingsCache.clear();
  for (const row of await dbAll('SELECT key, value FROM settings')) {
    settingsCache.set(row.key, row.value);
  }
}
function getSetting(key, fallback = '') {
  return settingsCache.has(key) ? settingsCache.get(key) : fallback;
}
async function setSetting(key, value) {
  settingsCache.set(key, value);
  await dbRun(
    'INSERT INTO settings (key, value) VALUES (?, ?) ON CONFLICT(key) DO UPDATE SET value = excluded.value',
    key, value);
}

// ---------- database init ----------
const sleep = (ms) => new Promise((r) => setTimeout(r, ms));
async function initDb() {
  if (USE_PG) {
    // The database may still be provisioning on first deploy; retry briefly.
    let lastErr = null;
    for (let attempt = 1; attempt <= 15; attempt++) {
      try {
        await pgPool.query('SELECT 1');
        lastErr = null;
        break;
      } catch (e) {
        lastErr = e;
        console.log(`Waiting for PostgreSQL (attempt ${attempt}/15): ${e.message}`);
        await sleep(2000);
      }
    }
    if (lastErr) throw lastErr;
    await dbExec(PG_SCHEMA);
    await dbExec('ALTER TABLE tickets ADD COLUMN IF NOT EXISTS served_by TEXT');
    await dbExec('ALTER TABLE tickets ADD COLUMN IF NOT EXISTS served_by_employee_id INTEGER');
    await dbExec('ALTER TABLE tickets ADD COLUMN IF NOT EXISTS customer_name TEXT');
    await dbExec("ALTER TABLE tickets ADD COLUMN IF NOT EXISTS source TEXT NOT NULL DEFAULT 'self'");
    await dbExec('ALTER TABLE tickets ADD COLUMN IF NOT EXISTS added_by TEXT');
    await dbExec('ALTER TABLE tickets ADD COLUMN IF NOT EXISTS added_by_employee_id INTEGER');
  } else {
    await dbExec(SQLITE_SCHEMA);
    // migrations for databases created before employee accounts / per-employee slots
    const cols = (await dbAll('PRAGMA table_info(tickets)')).map((c) => c.name);
    if (!cols.includes('served_by')) {
      await dbExec('ALTER TABLE tickets ADD COLUMN served_by TEXT');
    }
    if (!cols.includes('served_by_employee_id')) {
      await dbExec('ALTER TABLE tickets ADD COLUMN served_by_employee_id INTEGER');
    }
    if (!cols.includes('customer_name')) {
      await dbExec('ALTER TABLE tickets ADD COLUMN customer_name TEXT');
    }
    if (!cols.includes('source')) {
      await dbExec("ALTER TABLE tickets ADD COLUMN source TEXT NOT NULL DEFAULT 'self'");
    }
    if (!cols.includes('added_by')) {
      await dbExec('ALTER TABLE tickets ADD COLUMN added_by TEXT');
    }
    if (!cols.includes('added_by_employee_id')) {
      await dbExec('ALTER TABLE tickets ADD COLUMN added_by_employee_id INTEGER');
    }
  }
  await dbExec('CREATE INDEX IF NOT EXISTS idx_tickets_serving_employee ON tickets(day, status, served_by_employee_id)');
  // Backfill legacy serving/finished tickets only when the recorded name
  // matches exactly one employee; ambiguous names stay unassigned.
  await dbExec(`UPDATE tickets SET served_by_employee_id = (
      SELECT MIN(e.id) FROM employees e WHERE e.name = tickets.served_by)
    WHERE served_by_employee_id IS NULL AND served_by IS NOT NULL
      AND (SELECT COUNT(*) FROM employees e WHERE e.name = tickets.served_by) = 1`);
  await seedIfEmpty();
  await loadSettings();
}

// ---------- generic helpers ----------
const esc = (s) => String(s ?? '').replace(/[&<>"']/g, (c) =>
  ({ '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;', "'": '&#39;' }[c]));

function nowTZ() {
  return new Date(new Date().toLocaleString('en-US', { timeZone: TZ }));
}
function dayStr(d = nowTZ()) {
  return d.getFullYear() + '-' + String(d.getMonth() + 1).padStart(2, '0') + '-' + String(d.getDate()).padStart(2, '0');
}
function todayStr() { return dayStr(); }
function addDays(dateStr, n) {
  const d = new Date(dateStr + 'T12:00:00');
  d.setDate(d.getDate() + n);
  return dayStr(d);
}
function weekdayOf(dateStr) {
  return new Date(dateStr + 'T12:00:00').getDay(); // 0 = Sunday
}
function timeToMin(t) {
  const [h, m] = String(t).split(':').map(Number);
  return h * 60 + (m || 0);
}
function minToTime(min) {
  return String(Math.floor(min / 60)).padStart(2, '0') + ':' + String(min % 60).padStart(2, '0');
}
function fmtTime12(t, lang) {
  const [h, m] = String(t).split(':').map(Number);
  if (lang === 'en') {
    const suffix = h >= 12 ? 'PM' : 'AM';
    const h12 = h % 12 === 0 ? 12 : h % 12;
    return h12 + ':' + String(m).padStart(2, '0') + ' ' + suffix;
  }
  const suffix = h >= 12 ? 'م' : 'ص';
  const h12 = h % 12 === 0 ? 12 : h % 12;
  return h12 + ':' + String(m).padStart(2, '0') + ' ' + suffix;
}
function fmtDate(dateStr, lang) {
  const d = new Date(dateStr + 'T12:00:00');
  const wd = STR[lang].weekdays[d.getDay()];
  return wd + ' ' + d.getDate() + '/' + (d.getMonth() + 1) + '/' + d.getFullYear();
}
function minutesAgo(iso) {
  const diff = Date.now() - new Date(iso).getTime();
  return Math.max(0, Math.floor(diff / 60000));
}

function normalizeMobile(raw) {
  if (!raw) return null;
  let m = String(raw).replace(/[\s\-()]/g, '');
  m = m.replace(/[٠-٩]/g, (d) => '٠١٢٣٤٥٦٧٨٩'.indexOf(d)); // Arabic-Indic digits
  if (/^01[0125]\d{8}$/.test(m)) return m;                    // Egyptian mobile
  if (/^0020(1[0125]\d{8})$/.test(m)) return '0' + m.slice(4); // 0020 1xxxxxxxxx
  if (/^\+20(1[0125]\d{8})$/.test(m)) return '0' + m.slice(3); // +20 1xxxxxxxxx
  if (/^\+\d{8,15}$/.test(m)) return m;                        // other international
  return null;
}

function newToken() {
  return crypto.randomBytes(18).toString('base64url');
}

// ---------- i18n ----------
const STR = {
  ar: {
    dir: 'rtl',
    weekdays: ['الأحد', 'الاثنين', 'الثلاثاء', 'الأربعاء', 'الخميس', 'الجمعة', 'السبت'],
    home_heading: 'اختر فرعك واحجز دورك من موبايلك',
    choose_branch: 'اختر أقرب فرع ليك',
    open_now: 'بيستقبل عملاء دلوقتي',
    closed_now: 'مقفول دلوقتي',
    waiting_count: 'في الانتظار',
    now_serving: 'الرقم اللي بيتخدم دلوقتي',
    footer_note: 'احجز دورك في ثواني',
    opening_hours: 'مواعيد الشغل',
    today: 'النهاردة',
    closed_day: 'إجازة',
    book_now: 'احجز دورك دلوقتي',
    service: 'الخدمة',
    choose_service: 'اختر الخدمة',
    mobile: 'رقم الموبايل',
    mobile_hint: 'مثال: 01012345678',
    privacy_note: 'رقمك بيظهر للموظفين والإدارة بس، ومش بيتنشر.',
    advance_link: 'أو احجز معاد مسبق',
    branch_closed_msg: 'الفرع مقفول دلوقتي. جرب فرع تاني أو ارجع في مواعيد الشغل.',
    back_branches: 'رجوع للفروع',
    back_branch: 'رجوع لصفحة الفرع',
    your_number: 'رقمك',
    branch: 'الفرع',
    people_ahead: 'قدامك',
    person: 'شخص',
    persons: 'أشخاص',
    nobody_ahead: 'مفيش حد قدامك، دورك اللي جاي',
    state_waiting: 'استنى دورك، الصفحة دي هتتحدث لوحدها لما يقرب.',
    state_serving: 'دورك دلوقتي! اتفضل للفرع.',
    state_done: 'تمت خدمتك. شكراً ليك!',
    state_noshow: 'تم تخطي رقمك عشان ما حضرتش. احجز دور جديد لو لسه محتاج الخدمة.',
    state_cancelled: 'تم إلغاء الحجز.',
    cancel_booking: 'إلغاء الحجز',
    confirm_cancel: 'متأكد إنك عايز تلغي الحجز؟',
    duplicate_note: 'عندك حجز دور شغال أصلاً في الفرع ده، وده رقمك:',
    keep_page: 'خلي الصفحة دي مفتوحة عشان تتابع دورك.',
    appt_title: 'حجز معاد مسبق',
    appt_intro: 'اختر اليوم والساعة، هتاخد رقم حجز وتدخل الدور في معادك.',
    date: 'اليوم',
    time: 'الساعة',
    choose_time: 'اختر الساعة',
    slot_taken: 'محجوز',
    no_slots: 'مفيش مواعيد متاحة في اليوم ده.',
    confirm_appt: 'تأكيد الحجز',
    appt_rules_title: 'قواعد الحجز المسبق',
    appt_rule1: 'تقدر تحجز لحد أسبوع لقدام.',
    appt_rule2: 'بحد أقصى 3 حجوزات قادمة لرقم الموبايل الواحد.',
    appt_rule3: 'تعالى قبل معادك بـ10 دقايق.',
    appt_number: 'رقم الحجز',
    appt_confirmed: 'تم تأكيد حجزك',
    appt_cancelled: 'تم إلغاء الحجز المسبق.',
    appt_arrived: 'تم تسجيل حضورك ودخلت الدور.',
    err_invalid_mobile: 'رقم الموبايل مش صحيح. اكتبه بصيغة 01xxxxxxxxx أو برقم دولي يبدأ بـ +.',
    err_choose_service: 'اختر الخدمة الأول.',
    err_branch_closed: 'الفرع مقفول دلوقتي ومش بيستقبل حجوزات.',
    err_slot_taken: 'المعاد ده اتحجز خلاص، اختر معاد تاني.',
    err_max_appt: 'وصلت للحد الأقصى: 3 حجوزات قادمة لرقم الموبايل ده.',
    err_date_range: 'تقدر تحجز من النهاردة لحد أسبوع لقدام بس.',
    err_time_past: 'المعاد ده عدى، اختر معاد تاني.',
    err_not_found: 'الصفحة مش موجودة.',
    // admin
    admin: 'لوحة التحكم',
    admin_login: 'تسجيل دخول المدير',
    admin_setup: 'إنشاء حساب المدير',
    admin_setup_intro: 'دي أول مرة تشغل النظام. اعمل حساب المدير اللي هتتحكم بيه في كل حاجة، واحفظ الباسورد في مكان آمن.',
    username: 'اسم المستخدم',
    password: 'كلمة السر',
    password_confirm: 'تأكيد كلمة السر',
    login_btn: 'دخول',
    logout: 'خروج',
    create_account: 'إنشاء الحساب',
    err_bad_login: 'اسم المستخدم أو كلمة السر غلط.',
    err_locked: 'محاولات دخول كتير غلط. استنى شوية وحاول تاني.',
    err_username_short: 'اسم المستخدم لازم يكون 3 حروف على الأقل.',
    err_password_short: 'كلمة السر لازم تكون 8 حروف على الأقل.',
    err_password_mismatch: 'كلمة السر وتأكيدها مش زي بعض.',
    overview: 'نظرة عامة',
    branches: 'الفروع',
    services: 'الخدمات',
    queue_control: 'إدارة الدور',
    appointments: 'الحجوزات المسبقة',
    settings: 'الإعدادات',
    display_screen: 'شاشة العرض',
    total_waiting: 'في الانتظار دلوقتي',
    tickets_today: 'تذاكر النهاردة',
    appts_today: 'حجوزات النهاردة',
    open: 'مفتوح',
    closed: 'مقفول',
    open_branch: 'افتح الفرع',
    close_branch: 'اقفل الفرع',
    add_branch: 'إضافة فرع',
    edit_branch: 'تعديل فرع',
    branch_name_ar: 'اسم الفرع (عربي)',
    branch_name_en: 'اسم الفرع (إنجليزي)',
    sort_order: 'ترتيب الظهور',
    save: 'حفظ',
    add: 'إضافة',
    edit: 'تعديل',
    del: 'حذف',
    confirm_delete_branch: 'متأكد إنك عايز تحذف الفرع ده؟ هيتمسح معاه كل تذاكره وحجوزاته.',
    confirm_delete_service: 'متأكد إنك عايز تحذف الخدمة دي؟',
    service_name_ar: 'اسم الخدمة (عربي)',
    service_name_en: 'اسم الخدمة (إنجليزي)',
    add_service: 'إضافة خدمة',
    call_next: 'نادي على اللي بعده',
    current_serving: 'بيتخدم دلوقتي',
    nobody_serving: 'مفيش حد بيتخدم دلوقتي',
    waiting_list: 'قائمة الانتظار',
    number: 'الرقم',
    waited: 'استنى',
    minute: 'دقيقة',
    done_btn: 'تمت الخدمة',
    noshow_btn: 'لم يحضر',
    cancel_btn: 'إلغاء',
    no_waiting: 'مفيش حد في الانتظار.',
    today_finished: 'خلصوا النهاردة',
    status_done: 'تمت',
    status_noshow: 'لم يحضر',
    status_cancelled: 'ملغي',
    status_booked: 'محجوز',
    status_arrived: 'حضر',
    pull_to_queue: 'دخّله الدور دلوقتي',
    no_appointments: 'مفيش حجوزات مسبقة قادمة.',
    all_branches: 'كل الفروع',
    brand_name_ar: 'اسم النشاط (عربي)',
    brand_name_en: 'اسم النشاط (إنجليزي)',
    tagline_ar: 'الشعار (عربي)',
    tagline_en: 'الشعار (إنجليزي)',
    change_password: 'تغيير كلمة السر',
    current_password: 'كلمة السر الحالية',
    new_password: 'كلمة السر الجديدة',
    err_current_password: 'كلمة السر الحالية غلط.',
    data_tools: 'أدوات البيانات',
    reset_today: 'تصفير دور النهاردة',
    reset_today_desc: 'يمسح كل تذاكر النهاردة في كل الفروع.',
    clear_all: 'مسح كل التذاكر والحجوزات',
    clear_all_desc: 'يمسح كل التذاكر والحجوزات المسبقة نهائياً. الفروع والخدمات والإعدادات هتفضل زي ما هي.',
    confirm_reset: 'متأكد؟ هيتمسح دور النهاردة كله.',
    confirm_clear: 'متأكد؟ هيتمسح كل التذاكر والحجوزات نهائياً ومفيش رجوع.',
    saved_ok: 'اتحفظ بنجاح.',
    done_ok: 'تم بنجاح.',
    next_numbers: 'الأرقام اللي جاية',
    welcome: 'أهلاً بيك',
    // employees / staff
    login_title: 'تسجيل الدخول',
    staff_panel: 'لوحة الموظفين',
    employees: 'الموظفين',
    add_employee: 'إضافة موظف',
    edit_employee: 'تعديل موظف',
    employee_name: 'اسم الموظف',
    assigned_branch: 'الفرع',
    initial_password: 'كلمة سر مبدئية',
    active: 'مفعّل',
    disabled: 'موقوف',
    enable: 'تفعيل',
    disable: 'إيقاف',
    reset_password: 'تعيين كلمة سر جديدة',
    confirm_delete_employee: 'متأكد إنك عايز تحذف الموظف ده؟ مش هيقدر يدخل النظام تاني.',
    err_name_required: 'اكتب اسم الموظف.',
    err_username_taken: 'اسم المستخدم ده مستخدم أصلاً، اختر اسم تاني.',
    err_employee_not_found: 'الموظف مش موجود.',
    served_by: 'بيستقبله',
    served_by_short: 'استقبله',
    my_current_customer: 'العميل الحالي عندك',
    colleagues_serving: 'زملائك بيخدموا دلوقتي',
    staff_slots: 'الموظفين وعميل كل واحد',
    management: 'الإدارة',
    employee: 'الموظف',
    current_ticket: 'العميل الحالي',
    no_current_customer: 'مفيش عميل حالي',
    finish_current_first: 'خلّص العميل الحالي الأول (تمت الخدمة أو لم يحضر) وبعدين نادي على اللي بعده.',
    err_already_serving: 'عندك عميل حالي أصلاً. خلّصه الأول وبعدين نادي على اللي بعده.',
    err_not_your_ticket: 'التذكرة دي مش بتاعتك، دي مع زميل تاني.',
    serving_you: 'بيستقبلك',
    counter: 'شباك',
    counter_available: 'متاح',
    counter_busy: 'مشغول',
    forbidden: 'الصفحة دي مش متاحة لحسابك.',
    go_staff_panel: 'روح للوحة الموظفين',
    no_branch_assigned: 'مش متعيّن لك فرع لسه. كلم المدير يعيّن لك فرع عشان تقدر تستقبل العملاء.',
    my_branch: 'فرعك',
    change_my_password: 'تغيير كلمة السر بتاعتي',
    employee_hint: 'الموظف يقدر يستقبل العملاء ويدير الدور في فرعه بس، ومش يقدر يدخل إعدادات النظام.',
    no_employees: 'مفيش موظفين لسه. ضيف أول موظف من تحت.',
    // QR booking poster
    qr_booking: 'QR الحجز',
    qr_all_branches: 'QR كل الفروع',
    qr_scan: 'امسح الكود واحجز دورك من موبايلك',
    qr_download_png: 'تنزيل PNG',
    qr_download_svg: 'تنزيل SVG',
    qr_print_poster: 'طباعة ملصق',
    qr_link: 'رابط الحجز',
    qr_hint_branch: 'اطبع الملصق وحطه عند مدخل الفرع أو الكاونتر. العميل يمسح الكود بموبايله فيفتح صفحة حجز الفرع ده على طول وياخد دوره من غير ما يقف في طابور.',
    qr_hint_all: 'اطبع الملصق وحطه في مكان واضح. العميل يمسح الكود بموبايله فيختار الفرع ويحجز دوره على طول.',
    qr_domain_note: 'الكود مربوط برابط الموقع الحالي. لو الدومين اتغير، اطبع ملصق جديد من هنا.',
    // walk-in customers added manually by staff
    add_customer: 'إضافة عميل',
    add_customer_hint: 'لو العميل مش عارف يحجز من موبايله، ضيفه هنا وهياخد رقم في الدور زي أي عميل.',
    customer: 'العميل',
    customer_name_optional: 'اسم العميل (اختياري)',
    mobile_optional: 'رقم الموبايل (اختياري)',
    add_to_queue: 'ضيفه للدور',
    walkin_added: 'اتضاف العميل للدور. قوله رقمه:',
    walkin_duplicate: 'رقم الموبايل ده عنده دور شغال أصلاً في الفرع ده. قوله رقمه:',
    serve_now: 'استقبله دلوقتي',
    ahead_of_them: 'قدامه',
    nobody_ahead_them: 'مفيش حد قدامه، هو اللي جاي',
    source: 'المصدر',
    source_manual: 'يدوي',
    source_self: 'حجز ذاتي',
    source_appointment: 'حجز مسبق',
    err_not_first: 'العميل ده مش الأول في الانتظار دلوقتي. نادي على اللي بعده لما ييجي دوره.',
  },
  en: {
    dir: 'ltr',
    weekdays: ['Sunday', 'Monday', 'Tuesday', 'Wednesday', 'Thursday', 'Friday', 'Saturday'],
    home_heading: 'Choose your branch and book your turn from your phone',
    choose_branch: 'Choose the branch nearest you',
    open_now: 'Accepting customers now',
    closed_now: 'Closed now',
    waiting_count: 'Waiting',
    now_serving: 'Now serving',
    footer_note: 'Book your turn in seconds',
    opening_hours: 'Opening hours',
    today: 'Today',
    closed_day: 'Closed',
    book_now: 'Book my turn now',
    service: 'Service',
    choose_service: 'Choose a service',
    mobile: 'Mobile number',
    mobile_hint: 'Example: 01012345678',
    privacy_note: 'Your number is shown only to staff and management.',
    advance_link: 'Or book an advance appointment',
    branch_closed_msg: 'This branch is closed now. Try another branch or come back during opening hours.',
    back_branches: 'Back to branches',
    back_branch: 'Back to branch page',
    your_number: 'Your number',
    branch: 'Branch',
    people_ahead: 'Ahead of you',
    person: 'person',
    persons: 'people',
    nobody_ahead: 'Nobody ahead of you — you are next',
    state_waiting: 'Please wait your turn. This page updates automatically as it gets closer.',
    state_serving: "It's your turn now! Please come to the branch.",
    state_done: 'You have been served. Thank you!',
    state_noshow: 'Your number was skipped because you were not there. Book a new turn if you still need the service.',
    state_cancelled: 'Booking cancelled.',
    cancel_booking: 'Cancel booking',
    confirm_cancel: 'Are you sure you want to cancel this booking?',
    duplicate_note: 'You already have an active ticket at this branch. This is your number:',
    keep_page: 'Keep this page open to follow your turn.',
    appt_title: 'Book an advance appointment',
    appt_intro: 'Choose a day and time, get an appointment number, and join the queue at your time.',
    date: 'Date',
    time: 'Time',
    choose_time: 'Choose a time',
    slot_taken: 'Booked',
    no_slots: 'No available times on this day.',
    confirm_appt: 'Confirm appointment',
    appt_rules_title: 'Advance booking rules',
    appt_rule1: 'You can book up to one week ahead.',
    appt_rule2: 'Maximum 3 upcoming appointments per mobile number.',
    appt_rule3: 'Please arrive 10 minutes early.',
    appt_number: 'Appointment number',
    appt_confirmed: 'Your appointment is confirmed',
    appt_cancelled: 'Advance appointment cancelled.',
    appt_arrived: 'You have been checked in and joined the queue.',
    err_invalid_mobile: 'Invalid mobile number. Use the format 01xxxxxxxxx or an international number starting with +.',
    err_choose_service: 'Please choose a service first.',
    err_branch_closed: 'This branch is closed now and is not accepting bookings.',
    err_slot_taken: 'This time was just booked. Please choose another time.',
    err_max_appt: 'Limit reached: 3 upcoming appointments for this mobile number.',
    err_date_range: 'You can book from today up to one week ahead only.',
    err_time_past: 'This time has passed. Please choose another time.',
    err_not_found: 'Page not found.',
    admin: 'Admin Dashboard',
    admin_login: 'Admin Login',
    admin_setup: 'Create Admin Account',
    admin_setup_intro: 'This is the first time the system runs. Create the admin account that controls everything, and keep the password somewhere safe.',
    username: 'Username',
    password: 'Password',
    password_confirm: 'Confirm password',
    login_btn: 'Log in',
    logout: 'Log out',
    create_account: 'Create account',
    err_bad_login: 'Wrong username or password.',
    err_locked: 'Too many failed login attempts. Please wait a while and try again.',
    err_username_short: 'Username must be at least 3 characters.',
    err_password_short: 'Password must be at least 8 characters.',
    err_password_mismatch: 'Password and confirmation do not match.',
    overview: 'Overview',
    branches: 'Branches',
    services: 'Services',
    queue_control: 'Queue Control',
    appointments: 'Advance Appointments',
    settings: 'Settings',
    display_screen: 'Display Screen',
    total_waiting: 'Waiting now',
    tickets_today: "Today's tickets",
    appts_today: "Today's appointments",
    open: 'Open',
    closed: 'Closed',
    open_branch: 'Open branch',
    close_branch: 'Close branch',
    add_branch: 'Add branch',
    edit_branch: 'Edit branch',
    branch_name_ar: 'Branch name (Arabic)',
    branch_name_en: 'Branch name (English)',
    sort_order: 'Display order',
    save: 'Save',
    add: 'Add',
    edit: 'Edit',
    del: 'Delete',
    confirm_delete_branch: 'Delete this branch? All its tickets and appointments will be deleted too.',
    confirm_delete_service: 'Delete this service?',
    service_name_ar: 'Service name (Arabic)',
    service_name_en: 'Service name (English)',
    add_service: 'Add service',
    call_next: 'Call next',
    current_serving: 'Now serving',
    nobody_serving: 'Nobody is being served now',
    waiting_list: 'Waiting list',
    number: 'Number',
    waited: 'Waited',
    minute: 'min',
    done_btn: 'Done',
    noshow_btn: 'No-show',
    cancel_btn: 'Cancel',
    no_waiting: 'Nobody is waiting.',
    today_finished: 'Finished today',
    status_done: 'Done',
    status_noshow: 'No-show',
    status_cancelled: 'Cancelled',
    status_booked: 'Booked',
    status_arrived: 'Arrived',
    pull_to_queue: 'Pull into queue now',
    no_appointments: 'No upcoming advance appointments.',
    all_branches: 'All branches',
    brand_name_ar: 'Business name (Arabic)',
    brand_name_en: 'Business name (English)',
    tagline_ar: 'Tagline (Arabic)',
    tagline_en: 'Tagline (English)',
    change_password: 'Change password',
    current_password: 'Current password',
    new_password: 'New password',
    err_current_password: 'Current password is wrong.',
    data_tools: 'Data tools',
    reset_today: "Reset today's queues",
    reset_today_desc: "Deletes all of today's tickets in every branch.",
    clear_all: 'Clear all tickets & appointments',
    clear_all_desc: 'Permanently deletes all tickets and advance appointments. Branches, services and settings stay as they are.',
    confirm_reset: "Are you sure? Today's whole queue will be deleted.",
    confirm_clear: 'Are you sure? All tickets and appointments will be permanently deleted.',
    saved_ok: 'Saved successfully.',
    done_ok: 'Done successfully.',
    next_numbers: 'Next numbers',
    welcome: 'Welcome',
    // employees / staff
    login_title: 'Staff Login',
    staff_panel: 'Staff Panel',
    employees: 'Employees',
    add_employee: 'Add employee',
    edit_employee: 'Edit employee',
    employee_name: 'Employee name',
    assigned_branch: 'Branch',
    initial_password: 'Initial password',
    active: 'Active',
    disabled: 'Disabled',
    enable: 'Enable',
    disable: 'Disable',
    reset_password: 'Set a new password',
    confirm_delete_employee: 'Delete this employee? They will no longer be able to log in.',
    err_name_required: 'Please enter the employee name.',
    err_username_taken: 'This username is already taken. Choose another one.',
    err_employee_not_found: 'Employee not found.',
    served_by: 'Served by',
    served_by_short: 'Served by',
    my_current_customer: 'Your current customer',
    colleagues_serving: 'Your colleagues are serving now',
    staff_slots: 'Employees and their current customers',
    management: 'Management',
    employee: 'Employee',
    current_ticket: 'Current customer',
    no_current_customer: 'No current customer',
    finish_current_first: 'Finish your current customer first (Done or No-show), then call the next one.',
    err_already_serving: 'You already have a current customer. Finish them first, then call the next one.',
    err_not_your_ticket: 'This ticket is not yours; a colleague is serving it.',
    serving_you: 'You are being served by',
    counter: 'Counter',
    counter_available: 'Available',
    counter_busy: 'Busy',
    forbidden: 'This page is not available for your account.',
    go_staff_panel: 'Go to the staff panel',
    no_branch_assigned: 'No branch is assigned to you yet. Ask the admin to assign you a branch so you can receive customers.',
    my_branch: 'Your branch',
    change_my_password: 'Change my password',
    employee_hint: 'An employee can receive customers and manage the queue at his branch only, and cannot access system settings.',
    no_employees: 'No employees yet. Add the first one below.',
    // QR booking poster
    qr_booking: 'Booking QR',
    qr_all_branches: 'All-branches QR',
    qr_scan: 'Scan the code and book your turn from your phone',
    qr_download_png: 'Download PNG',
    qr_download_svg: 'Download SVG',
    qr_print_poster: 'Print poster',
    qr_link: 'Booking link',
    qr_hint_branch: 'Print the poster and put it at the branch entrance or counter. The customer scans the code with their phone and this branch\'s booking page opens right away, so they take their turn without standing in line.',
    qr_hint_all: 'Print the poster and put it somewhere visible. The customer scans the code with their phone, picks a branch, and books their turn right away.',
    qr_domain_note: 'The code points to the current site address. If the domain changes, print a new poster from here.',
    // walk-in customers added manually by staff
    add_customer: 'Add customer',
    add_customer_hint: "If the customer can't book from their phone, add them here and they will take a number in the queue like anyone else.",
    customer: 'Customer',
    customer_name_optional: 'Customer name (optional)',
    mobile_optional: 'Mobile number (optional)',
    add_to_queue: 'Add to queue',
    walkin_added: 'Customer added to the queue. Tell them their number:',
    walkin_duplicate: 'This mobile number already has an active ticket at this branch. Their number is:',
    serve_now: 'Serve them now',
    ahead_of_them: 'Ahead of them',
    nobody_ahead_them: 'Nobody ahead of them — they are next',
    source: 'Source',
    source_manual: 'Manual',
    source_self: 'Self-booked',
    source_appointment: 'Advance appointment',
    err_not_first: 'This customer is not first in the waiting queue right now. Call the next one when their turn comes.',
  },
};
function t(lang, key) {
  return (STR[lang] && STR[lang][key]) || STR.ar[key] || key;
}
function brandName(lang) { return getSetting(lang === 'en' ? 'brand_en' : 'brand_ar', 'برناسوس'); }
function tagline(lang) { return getSetting(lang === 'en' ? 'tagline_en' : 'tagline_ar', ''); }
function localName(row, lang) {
  if (lang === 'en') return row.name_en || row.name_ar;
  return row.name_ar || row.name_en;
}

// ---------- auth / sessions ----------
function hashPassword(pw) {
  const salt = crypto.randomBytes(16).toString('hex');
  const hash = crypto.scryptSync(pw, salt, 64).toString('hex');
  return { salt, hash };
}
function verifyPassword(pw, salt, hash) {
  const h = crypto.scryptSync(pw, salt, 64);
  const orig = Buffer.from(hash, 'hex');
  return h.length === orig.length && crypto.timingSafeEqual(h, orig);
}
// principal: { role: 'admin'|'employee', id, username, name,
//              branch_id, all_branches, session_version }
function signSession(principal) {
  const payload = Buffer.from(JSON.stringify({
    r: principal.role,
    a: principal.id,
    v: principal.session_version || 1,
    exp: Date.now() + 7 * 24 * 3600 * 1000,
  })).toString('base64url');
  const sig = crypto.createHmac('sha256', SECRET).update(payload).digest('base64url');
  return payload + '.' + sig;
}
async function verifySession(token) {
  if (!token || typeof token !== 'string') return null;
  const [payload, sig] = token.split('.');
  if (!payload || !sig) return null;
  const expected = crypto.createHmac('sha256', SECRET).update(payload).digest('base64url');
  const a = Buffer.from(sig);
  const b = Buffer.from(expected);
  if (a.length !== b.length || !crypto.timingSafeEqual(a, b)) return null;
  try {
    const data = JSON.parse(Buffer.from(payload, 'base64url').toString('utf8'));
    if (!data.a || !data.exp || data.exp < Date.now()) return null;
    if (data.r === 'employee') {
      const emp = await dbGet('SELECT * FROM employees WHERE id = ?', data.a);
      // deleted, disabled, or password reset/changed => session invalid
      if (!emp || !emp.active || emp.session_version !== (data.v || 1)) return null;
      return {
        role: 'employee', id: emp.id, username: emp.username, name: emp.name,
        branch_id: emp.branch_id, all_branches: !!emp.all_branches,
        session_version: emp.session_version,
      };
    }
    // admin (also accepts pre-employee tokens that have no role field)
    const admin = await dbGet('SELECT id, username FROM admins WHERE id = ?', data.a);
    if (!admin) return null;
    return {
      role: 'admin', id: admin.id, username: admin.username, name: admin.username,
      branch_id: null, all_branches: true, session_version: 1,
    };
  } catch {
    return null;
  }
}
function canAccessBranch(ctx, branchId) {
  if (!ctx.user) return false;
  if (ctx.user.role === 'admin' || ctx.user.all_branches) return true;
  return ctx.user.branch_id != null && Number(ctx.user.branch_id) === Number(branchId);
}
async function usernameTaken(username, exceptEmployeeId) {
  const admin = await dbGet('SELECT id FROM admins WHERE username = ? COLLATE NOCASE', username);
  if (admin) return true;
  const emp = await dbGet('SELECT id FROM employees WHERE username = ? COLLATE NOCASE', username);
  return !!emp && emp.id !== exceptEmployeeId;
}
function csrfToken(sessionToken) {
  return crypto.createHmac('sha256', SECRET).update('csrf:' + sessionToken).digest('base64url');
}
function checkCsrf(ctx, body) {
  if (!ctx.sessionToken || !body || !body._csrf) return false;
  const expected = csrfToken(ctx.sessionToken);
  const a = Buffer.from(String(body._csrf));
  const b = Buffer.from(expected);
  return a.length === b.length && crypto.timingSafeEqual(a, b);
}
function csrfField(ctx) {
  return `<input type="hidden" name="_csrf" value="${esc(csrfToken(ctx.sessionToken))}">`;
}
async function adminExists() {
  return (await dbGet('SELECT COUNT(*) AS c FROM admins')).c > 0;
}

// ---------- cookies ----------
function parseCookies(req) {
  const out = {};
  const header = req.headers.cookie || '';
  for (const part of header.split(';')) {
    const idx = part.indexOf('=');
    if (idx > 0) out[part.slice(0, idx).trim()] = decodeURIComponent(part.slice(idx + 1).trim());
  }
  return out;
}
function cookieHeader(name, value, opts = {}) {
  let s = `${name}=${encodeURIComponent(value)}; Path=/; SameSite=Lax`;
  if (opts.httpOnly !== false) s += '; HttpOnly';
  if (opts.maxAge) s += `; Max-Age=${opts.maxAge}`;
  if (opts.secure) s += '; Secure';
  return s;
}
function isHttps(req) {
  return req.headers['x-forwarded-proto'] === 'https' || (req.socket && req.socket.encrypted);
}

// Absolute URL for links that leave the site (e.g. printed QR codes).
// Respects the proxy headers Render sets (X-Forwarded-Proto / -Host).
function absoluteUrl(req, path) {
  const proto = String(req.headers['x-forwarded-proto'] || '').split(',')[0].trim() === 'https'
    || (req.socket && req.socket.encrypted) ? 'https' : 'http';
  let host = String(req.headers['x-forwarded-host'] || req.headers.host || 'localhost')
    .split(',')[0].trim();
  if (!/^[a-zA-Z0-9.\-:]+$/.test(host) && !/^\[[0-9a-fA-F:]+\](:\d+)?$/.test(host)) host = 'localhost';
  return `${proto}://${host}${path}`;
}

// ---------- responses ----------
function sendHtml(res, status, html, extraHeaders = {}) {
  res.writeHead(status, {
    'Content-Type': 'text/html; charset=utf-8',
    'X-Content-Type-Options': 'nosniff',
    'X-Frame-Options': 'SAMEORIGIN',
    'Referrer-Policy': 'same-origin',
    ...extraHeaders,
  });
  res.end(html);
}
function sendJson(res, status, obj) {
  res.writeHead(status, {
    'Content-Type': 'application/json; charset=utf-8',
    'X-Content-Type-Options': 'nosniff',
    'Cache-Control': 'no-store',
  });
  res.end(JSON.stringify(obj));
}
function redirect(res, location, cookies) {
  const headers = { Location: location };
  if (cookies && cookies.length) headers['Set-Cookie'] = cookies;
  res.writeHead(302, headers);
  res.end();
}

// ---------- QR code (booking poster) ----------
// Compact QR Code encoder: byte mode, error-correction level M, versions 1-10.
// Implemented from the QR Code specification (ISO/IEC 18004); no dependencies,
// so the zero-install SQLite path is preserved. Verified by decoding the
// generated codes back with an independent decoder (zxing-cpp).
// [totalCodewords, ecCodewordsPerBlock, group1Blocks, group1DataCw, group2Blocks, group2DataCw]
const QR_TABLE_M = [
  null,
  [26, 10, 1, 16, 0, 0],    // V1
  [44, 16, 1, 28, 0, 0],    // V2
  [70, 26, 1, 44, 0, 0],    // V3
  [100, 18, 2, 32, 0, 0],   // V4
  [134, 24, 2, 43, 0, 0],   // V5
  [172, 16, 4, 27, 0, 0],   // V6
  [196, 18, 4, 31, 0, 0],   // V7
  [242, 22, 2, 38, 2, 39],  // V8
  [292, 22, 3, 36, 2, 37],  // V9
  [346, 26, 4, 43, 1, 44],  // V10
];
const QR_ALIGN = [null, [], [6, 18], [6, 22], [6, 26], [6, 30], [6, 34],
  [6, 22, 38], [6, 24, 42], [6, 26, 46], [6, 28, 50]];
const QR_REMAINDER_BITS = [0, 0, 7, 7, 7, 7, 7, 0, 0, 0, 0];

// GF(256) tables, primitive polynomial x^8+x^4+x^3+x^2+1 (0x11D)
const GF_EXP = new Array(512);
const GF_LOG = new Array(256);
{
  let x = 1;
  for (let i = 0; i < 255; i++) {
    GF_EXP[i] = x;
    GF_LOG[x] = i;
    x <<= 1;
    if (x & 0x100) x ^= 0x11d;
  }
  for (let i = 255; i < 512; i++) GF_EXP[i] = GF_EXP[i - 255];
}
function gfMul(a, b) {
  return a === 0 || b === 0 ? 0 : GF_EXP[GF_LOG[a] + GF_LOG[b]];
}

// Reed-Solomon error-correction codewords for one block
function rsEc(data, ecLen) {
  // generator polynomial: product of (x - a^i) for i in 0..ecLen-1
  let gen = [1];
  for (let i = 0; i < ecLen; i++) {
    const next = new Array(gen.length + 1).fill(0);
    for (let j = 0; j < gen.length; j++) {
      next[j] ^= gfMul(gen[j], GF_EXP[i]);
      next[j + 1] ^= gen[j];
    }
    gen = next;
  }
  // gen is in ascending powers; divide data * x^ecLen by gen
  const res = new Array(ecLen).fill(0);
  for (const byte of data) {
    const factor = byte ^ res[ecLen - 1];
    for (let i = ecLen - 1; i > 0; i--) {
      res[i] = res[i - 1] ^ gfMul(gen[i], factor);
    }
    res[0] = gfMul(gen[0], factor);
  }
  return res.reverse();
}

function qrDataCodewords(bytes, version) {
  const [, ecPerBlock, g1n, g1len, g2n, g2len] = QR_TABLE_M[version];
  const dataCwTotal = g1n * g1len + g2n * g2len;
  const bits = [];
  const push = (val, len) => {
    for (let i = len - 1; i >= 0; i--) bits.push((val >>> i) & 1);
  };
  push(0b0100, 4); // byte mode
  push(bytes.length, version >= 10 ? 16 : 8);
  for (const b of bytes) push(b, 8);
  const capacityBits = dataCwTotal * 8;
  push(0, Math.min(4, capacityBits - bits.length)); // terminator
  while (bits.length % 8) bits.push(0);
  const pads = [0xec, 0x11];
  for (let i = 0; bits.length < capacityBits; i++) push(pads[i % 2], 8);
  const codewords = [];
  for (let i = 0; i < bits.length; i += 8) {
    let cw = 0;
    for (let j = 0; j < 8; j++) cw = (cw << 1) | bits[i + j];
    codewords.push(cw);
  }
  return codewords;
}

function qrFinalBits(bytes, version) {
  const [, ecPerBlock, g1n, g1len, g2n, g2len] = QR_TABLE_M[version];
  const data = qrDataCodewords(bytes, version);
  const blocks = [];
  let offset = 0;
  for (const [count, len] of [[g1n, g1len], [g2n, g2len]]) {
    for (let i = 0; i < count; i++) {
      const blockData = data.slice(offset, offset + len);
      offset += len;
      blocks.push({ data: blockData, ec: rsEc(blockData, ecPerBlock) });
    }
  }
  const out = [];
  const maxData = Math.max(g1len, g2len);
  for (let i = 0; i < maxData; i++) {
    for (const b of blocks) if (i < b.data.length) out.push(b.data[i]);
  }
  for (let i = 0; i < ecPerBlock; i++) {
    for (const b of blocks) out.push(b.ec[i]);
  }
  const bits = [];
  for (const cw of out) for (let i = 7; i >= 0; i--) bits.push((cw >>> i) & 1);
  for (let i = 0; i < QR_REMAINDER_BITS[version]; i++) bits.push(0);
  return bits;
}

function qrBaseMatrix(version) {
  const size = 17 + 4 * version;
  const m = Array.from({ length: size }, () => new Array(size).fill(-1));
  const set = (x, y, v) => { if (x >= 0 && x < size && y >= 0 && y < size) m[y][x] = v; };

  // finder patterns + separators
  const finder = (cx, cy) => {
    for (let dy = -4; dy <= 4; dy++) {
      for (let dx = -4; dx <= 4; dx++) {
        const d = Math.max(Math.abs(dx), Math.abs(dy));
        set(cx + dx, cy + dy, d === 3 || d <= 1 ? 1 : 0);
      }
    }
  };
  finder(3, 3);
  finder(size - 4, 3);
  finder(3, size - 4);

  // timing patterns
  for (let i = 8; i < size - 8; i++) {
    const v = i % 2 === 0 ? 1 : 0;
    if (m[6][i] === -1) m[6][i] = v;
    if (m[i][6] === -1) m[i][6] = v;
  }

  // alignment patterns (skip the three that would overlap finder patterns)
  const centers = QR_ALIGN[version];
  centers.forEach((cy, j) => {
    centers.forEach((cx, i) => {
      const last = centers.length - 1;
      if ((i === 0 && j === 0) || (i === 0 && j === last) || (i === last && j === 0)) return;
      for (let dy = -2; dy <= 2; dy++) {
        for (let dx = -2; dx <= 2; dx++) {
          const d = Math.max(Math.abs(dx), Math.abs(dy));
          m[cy + dy][cx + dx] = d === 2 || d === 0 ? 1 : 0;
        }
      }
    });
  });

  // reserve format information areas (filled after mask choice); dark module
  for (let i = 0; i < 9; i++) {
    if (m[8][i] === -1) m[8][i] = 0;
    if (m[i][8] === -1) m[i][8] = 0;
  }
  for (let i = 0; i < 8; i++) {
    if (m[8][size - 1 - i] === -1) m[8][size - 1 - i] = 0;
    if (m[size - 1 - i][8] === -1) m[size - 1 - i][8] = 0;
  }
  m[size - 8][8] = 1; // dark module

  // version information (versions >= 7)
  if (version >= 7) {
    let rem = version;
    for (let i = 0; i < 12; i++) rem = (rem << 1) ^ (((rem >>> 11) & 1) * 0x1f25);
    const bits = (version << 12) | (rem & 0xfff);
    for (let i = 0; i < 18; i++) {
      const v = (bits >>> i) & 1;
      m[Math.floor(i / 3)][size - 11 + (i % 3)] = v;
      m[size - 11 + (i % 3)][Math.floor(i / 3)] = v;
    }
  }
  return m;
}

function qrPlaceData(m, bits) {
  const size = m.length;
  let i = 0;
  let upward = true;
  for (let right = size - 1; right >= 1; right -= 2) {
    if (right === 6) right = 5; // skip timing column
    for (let vert = 0; vert < size; vert++) {
      const y = upward ? size - 1 - vert : vert;
      for (const x of [right, right - 1]) {
        if (m[y][x] === -1) {
          m[y][x] = i < bits.length ? bits[i++] : 0;
        }
      }
    }
    upward = !upward;
  }
}

const QR_MASKS = [
  (x, y) => (x + y) % 2 === 0,
  (x, y) => y % 2 === 0,
  (x) => x % 3 === 0,
  (x, y) => (x + y) % 3 === 0,
  (x, y) => (Math.floor(y / 2) + Math.floor(x / 3)) % 2 === 0,
  (x, y) => ((x * y) % 2) + ((x * y) % 3) === 0,
  (x, y) => (((x * y) % 2) + ((x * y) % 3)) % 2 === 0,
  (x, y) => (((x + y) % 2) + ((x * y) % 3)) % 2 === 0,
];

function qrApplyMask(base, dataMask, maskIdx) {
  const size = base.length;
  const m = base.map((row) => row.slice());
  const fn = QR_MASKS[maskIdx];
  for (let y = 0; y < size; y++) {
    for (let x = 0; x < size; x++) {
      if (dataMask[y][x] && fn(x, y)) m[y][x] ^= 1;
    }
  }
  // format information: EC level M = 00
  const data = (0b00 << 3) | maskIdx;
  let rem = data;
  for (let i = 0; i < 10; i++) rem = (rem << 1) ^ (((rem >>> 9) & 1) * 0x537);
  const bits = ((data << 10) | (rem & 0x3ff)) ^ 0x5412;
  const get = (i) => (bits >>> i) & 1;
  // first copy (around top-left finder)
  for (let i = 0; i <= 5; i++) m[i][8] = get(i);
  m[7][8] = get(6);
  m[8][8] = get(7);
  m[8][7] = get(8);
  for (let i = 9; i < 15; i++) m[8][14 - i] = get(i);
  // second copy (split along other finders)
  for (let i = 0; i < 8; i++) m[8][size - 1 - i] = get(i);
  for (let i = 8; i < 15; i++) m[size - 15 + i][8] = get(i);
  m[size - 8][8] = 1; // dark module
  return m;
}

function qrPenalty(m) {
  const size = m.length;
  let score = 0;
  const lines = [];
  for (let y = 0; y < size; y++) lines.push(m[y]);
  for (let x = 0; x < size; x++) lines.push(m.map((row) => row[x]));

  for (const line of lines) {
    // rule 1: runs of >= 5
    let runColor = line[0];
    let runLen = 1;
    for (let i = 1; i <= size; i++) {
      if (i < size && line[i] === runColor) { runLen++; continue; }
      if (runLen >= 5) score += 3 + (runLen - 5);
      runColor = line[i];
      runLen = 1;
    }
    // rule 3: finder-like pattern with 4-module light zone on either side
    const s = line.join('');
    for (let i = 0; i + 11 <= size; i++) {
      const w = s.slice(i, i + 11);
      if (w === '00001011101' || w === '10111010000') score += 40;
    }
  }
  // rule 2: 2x2 blocks
  for (let y = 0; y < size - 1; y++) {
    for (let x = 0; x < size - 1; x++) {
      const v = m[y][x];
      if (m[y][x + 1] === v && m[y + 1][x] === v && m[y + 1][x + 1] === v) score += 3;
    }
  }
  // rule 4: dark module proportion
  let dark = 0;
  for (const row of m) for (const v of row) dark += v;
  const percent = (dark * 100) / (size * size);
  score += Math.floor(Math.abs(percent - 50) / 5) * 10;
  return score;
}

function qrMatrix(text) {
  const bytes = Buffer.from(String(text), 'utf8');
  let version = 0;
  for (let v = 1; v <= 10; v++) {
    const [, , g1n, g1len, g2n, g2len] = QR_TABLE_M[v];
    const dataCw = g1n * g1len + g2n * g2len;
    const headerBits = 4 + (v >= 10 ? 16 : 8);
    if (headerBits + bytes.length * 8 <= dataCw * 8) { version = v; break; }
  }
  if (!version) throw new Error('QR content too long');
  const base = qrBaseMatrix(version);
  const size = base.length;
  const dataMask = base.map((row) => row.map((v) => v === -1));
  qrPlaceData(base, qrFinalBits(bytes, version));
  let best = null;
  let bestScore = Infinity;
  for (let mask = 0; mask < 8; mask++) {
    const candidate = qrApplyMask(base, dataMask, mask);
    const score = qrPenalty(candidate);
    if (score < bestScore) { bestScore = score; best = candidate; }
  }
  return { version, size, modules: best };
}


// Inline SVG rendering (includes the 4-module quiet zone scanners need)
function qrSvg(text) {
  const { size, modules } = qrMatrix(text);
  const total = size + 8;
  let d = '';
  for (let y = 0; y < size; y++) {
    for (let x = 0; x < size; x++) {
      if (modules[y][x]) d += `M${x + 4} ${y + 4}h1v1h-1z`;
    }
  }
  return `<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 ${total} ${total}" ` +
    `width="1024" height="1024" shape-rendering="crispEdges" role="img" aria-label="QR">` +
    `<rect width="${total}" height="${total}" fill="#ffffff"/>` +
    `<path d="${d}" fill="#111827"/></svg>`;
}

// PNG rendering with built-in zlib only (grayscale, quiet zone included)
const CRC_TABLE = (() => {
  const table = new Int32Array(256);
  for (let n = 0; n < 256; n++) {
    let c = n;
    for (let k = 0; k < 8; k++) c = c & 1 ? 0xedb88320 ^ (c >>> 1) : c >>> 1;
    table[n] = c;
  }
  return table;
})();
function crc32(buf) {
  let c = 0xffffffff;
  for (let i = 0; i < buf.length; i++) c = CRC_TABLE[(c ^ buf[i]) & 0xff] ^ (c >>> 8);
  return (c ^ 0xffffffff) >>> 0;
}
function pngChunk(type, data) {
  const len = Buffer.alloc(4);
  len.writeUInt32BE(data.length);
  const body = Buffer.concat([Buffer.from(type, 'ascii'), data]);
  const crc = Buffer.alloc(4);
  crc.writeUInt32BE(crc32(body));
  return Buffer.concat([len, body, crc]);
}
function qrPng(text, scale = 16) {
  const { size, modules } = qrMatrix(text);
  const total = size + 8;
  const px = total * scale;
  const raw = Buffer.alloc(px * (px + 1));
  for (let y = 0; y < px; y++) {
    const rowStart = y * (px + 1);
    raw[rowStart] = 0; // filter: none
    const my = Math.floor(y / scale) - 4;
    for (let x = 0; x < px; x++) {
      const mx = Math.floor(x / scale) - 4;
      const dark = mx >= 0 && mx < size && my >= 0 && my < size && modules[my][mx];
      raw[rowStart + 1 + x] = dark ? 0x11 : 0xff;
    }
  }
  const ihdr = Buffer.alloc(13);
  ihdr.writeUInt32BE(px, 0);
  ihdr.writeUInt32BE(px, 4);
  ihdr[8] = 8; // bit depth
  ihdr[9] = 0; // color type: grayscale
  return Buffer.concat([
    Buffer.from([0x89, 0x50, 0x4e, 0x47, 0x0d, 0x0a, 0x1a, 0x0a]),
    pngChunk('IHDR', ihdr),
    pngChunk('IDAT', zlib.deflateSync(raw, { level: 9 })),
    pngChunk('IEND', Buffer.alloc(0)),
  ]);
}

// ---------- design ----------
const CSS = `
:root{
  --bg:#eef2fa; --card:#ffffff; --navy:#03206e; --navy2:#0a3390; --navy-soft:#e3eafb;
  --yellow:#f6ca4d; --yellow-soft:#fbeec4; --yellow-dark:#7a5800;
  --text:#17233f; --muted:#5b6a8a; --border:#d7e0f2;
  --red:#dc2626; --red-soft:#fef2f2; --amber:#b45309; --amber-soft:#fffbeb;
  --shadow:0 2px 14px rgba(3,32,110,.10); --radius:18px;
}
*{box-sizing:border-box}
html{-webkit-text-size-adjust:100%}
body{margin:0;background:var(--bg);color:var(--text);
  font-family:"Segoe UI",Tahoma,"Noto Kufi Arabic","Helvetica Neue",Arial,sans-serif;
  line-height:1.6}
a{color:var(--navy2);text-decoration:none}
.wrap{max-width:560px;margin:0 auto;padding:16px 16px 40px}
.wrap-wide{max-width:980px;margin:0 auto;padding:16px 16px 48px}
header.top{display:flex;align-items:center;gap:12px;padding:14px 0 6px}
.brand-logo{height:66px;width:auto;display:block;flex:none}
@media(max-width:480px){.brand-logo{height:52px}}
.tagline{color:var(--muted);font-size:14px}
.lang-switch{margin-inline-start:auto;background:var(--card);border:1px solid var(--border);
  border-radius:999px;padding:6px 14px;font-weight:700;font-size:14px;box-shadow:var(--shadow)}
h1{font-size:24px;color:var(--navy);margin:18px 0 6px;line-height:1.4}
h2{font-size:19px;color:var(--navy);margin:22px 0 10px}
h3{font-size:16px;color:var(--navy);margin:16px 0 8px}
.sub{color:var(--muted);margin:0 0 16px}
.card{background:var(--card);border:1px solid var(--border);border-radius:var(--radius);
  box-shadow:var(--shadow);padding:18px;margin:14px 0}
.branch-card{display:flex;align-items:center;gap:12px;padding:18px}
.branch-card .name{font-size:19px;font-weight:800;color:var(--text)}
.branch-card .meta{color:var(--muted);font-size:13px;margin-top:2px}
.branch-card .chev{margin-inline-start:auto;color:var(--navy2);flex:none}
[dir="rtl"] .chev svg{transform:scaleX(-1)}
.badge{display:inline-flex;align-items:center;gap:6px;border-radius:999px;padding:3px 12px;
  font-size:13px;font-weight:700}
.badge .dot{width:8px;height:8px;border-radius:50%;background:currentColor}
.badge-open{background:#fbeec4;color:var(--yellow-dark)}
.badge-closed{background:#f3f4f6;color:#6b7280}
label{display:block;font-weight:700;margin:14px 0 6px;color:var(--navy)}
input[type=text],input[type=tel],input[type=password],input[type=date],input[type=time],
input[type=number],select{width:100%;padding:13px 14px;border:1.5px solid var(--border);
  border-radius:12px;font-size:16px;font-family:inherit;background:#fff;color:var(--text)}
input:focus,select:focus{outline:2px solid var(--yellow);border-color:var(--navy2)}
.hint{color:var(--muted);font-size:13px;margin-top:4px}
.btn{display:inline-block;width:100%;text-align:center;background:var(--navy);color:var(--yellow);
  border:none;border-radius:12px;padding:15px 18px;font-size:17px;font-weight:800;
  font-family:inherit;cursor:pointer;margin-top:18px}
.btn:hover{background:var(--navy2)}
.btn:disabled{background:#9ca3af;cursor:not-allowed}
.btn-secondary{background:#fff;color:var(--navy);border:1.5px solid var(--navy2)}
.btn-secondary:hover{background:var(--navy-soft)}
.btn-danger{background:var(--red)}
.btn-danger:hover{background:#b91c1c}
.btn-small{width:auto;padding:8px 16px;font-size:14px;margin-top:0;border-radius:10px}
.btn-yellow{background:var(--yellow);color:var(--navy)}
.btn-yellow:hover{background:#f9d97e}
.alert{border-radius:12px;padding:13px 16px;margin:14px 0;font-weight:600}
.alert-error{background:var(--red-soft);color:var(--red);border:1px solid #fecaca}
.alert-ok{background:#fbeec4;color:var(--yellow-dark);border:1px solid #eed488}
.alert-warn{background:var(--amber-soft);color:var(--amber);border:1px solid #fde68a}
.hours{width:100%;border-collapse:collapse;font-size:15px}
.hours td{padding:7px 4px;border-bottom:1px solid var(--border)}
.hours tr:last-child td{border-bottom:none}
.hours tr.today td{font-weight:800;color:var(--navy)}
.hours .today-tag{background:var(--yellow);color:var(--navy);border-radius:999px;
  padding:1px 10px;font-size:12px;font-weight:800;margin-inline-start:8px}
.stats{display:flex;gap:12px;margin:14px 0}
.stat{flex:1;background:var(--card);border:1px solid var(--border);border-radius:var(--radius);
  box-shadow:var(--shadow);padding:14px;text-align:center}
.stat .num{font-size:30px;font-weight:800;color:var(--navy);line-height:1.2}
.stat .lbl{color:var(--muted);font-size:13px}
.ticket{text-align:center;padding:28px 18px}
.ticket .lbl{color:var(--muted);font-weight:700}
.ticket .big{font-size:104px;font-weight:800;color:var(--navy);line-height:1.1;
  font-variant-numeric:tabular-nums}
.ticket.serving{border:2.5px solid var(--yellow);background:#fdf3d7}
.ticket .state{font-size:18px;font-weight:800;margin-top:8px}
.ticket.serving .state{color:var(--yellow-dark)}
.kv{display:flex;justify-content:space-between;padding:9px 2px;border-bottom:1px solid var(--border)}
.kv:last-child{border-bottom:none}
.kv .k{color:var(--muted)}
.kv .v{font-weight:800}
.slots{display:grid;grid-template-columns:repeat(auto-fill,minmax(96px,1fr));gap:9px;margin-top:8px}
.slot{position:relative}
.slot input{position:absolute;opacity:0;inset:0;cursor:pointer}
.slot span{display:block;text-align:center;padding:11px 4px;border:1.5px solid var(--border);
  border-radius:12px;background:#fff;font-weight:700;font-size:15px}
.slot input:checked + span{background:var(--navy);color:var(--yellow);border-color:var(--navy)}
.slot input:disabled{cursor:not-allowed}
.slot input:disabled + span{background:#f3f4f6;color:#9ca3af;text-decoration:line-through}
.rules{margin:8px 0;padding-inline-start:20px;color:var(--muted)}
footer.foot{text-align:center;color:var(--muted);font-size:13px;margin-top:28px}
nav.admin-nav{display:flex;flex-wrap:wrap;gap:8px;margin:14px 0}
nav.admin-nav a,nav.admin-nav button{background:var(--card);border:1px solid var(--border);
  border-radius:999px;padding:8px 16px;font-weight:700;font-size:14px;color:var(--navy);
  box-shadow:var(--shadow);font-family:inherit;cursor:pointer}
nav.admin-nav a.active{background:var(--navy);color:var(--yellow)}
table.data{width:100%;border-collapse:collapse;font-size:15px}
table.data th{text-align:start;color:var(--muted);font-size:13px;padding:8px 6px;border-bottom:2px solid var(--border)}
table.data td{padding:10px 6px;border-bottom:1px solid var(--border);vertical-align:middle}
.table-scroll{overflow-x:auto}
.inline-form{display:inline}
.row-flex{display:flex;gap:10px;flex-wrap:wrap;align-items:center}
.row-flex .grow{flex:1;min-width:160px}
.grid2{display:grid;grid-template-columns:1fr 1fr;gap:12px}
@media(max-width:640px){.grid2{grid-template-columns:1fr}.ticket .big{font-size:84px}}
.display-body{background:linear-gradient(160deg,#082a75,#020f38);color:#fff;min-height:100vh;
  display:flex;flex-direction:column;align-items:center;justify-content:center;text-align:center;padding:24px}
.display-logo{width:min(380px,72vw);height:auto;display:block;margin:0 auto 4px}
.display-branch{font-size:clamp(22px,4vw,40px);font-weight:800;color:#f6ca4d}
.display-lbl{font-size:clamp(16px,2.5vw,26px);color:#c9d8f7;margin-top:18px}
.display-num{font-size:clamp(140px,34vw,380px);font-weight:800;line-height:1.05;color:#fff;
  font-variant-numeric:tabular-nums;text-shadow:0 6px 40px rgba(246,202,77,.35)}
.display-next{font-size:clamp(18px,3vw,30px);color:#fbeec4;margin-top:10px}
.display-next b{background:rgba(255,255,255,.12);border-radius:12px;padding:2px 16px;margin:0 4px}
.display-serving{display:flex;flex-wrap:wrap;gap:18px;justify-content:center;margin:18px 0 6px;max-width:1100px}
.display-slot{background:rgba(255,255,255,.10);border:1.5px solid rgba(246,202,77,.45);
  border-radius:22px;padding:18px 30px;min-width:min(300px,86vw)}
.display-slot .n{font-size:clamp(72px,15vw,150px);font-weight:800;line-height:1.05;color:#fff;
  font-variant-numeric:tabular-nums;text-shadow:0 6px 40px rgba(246,202,77,.35)}
.display-slot .who{font-size:clamp(20px,3.4vw,34px);font-weight:800;color:#f6ca4d}
.display-slot .svc{font-size:clamp(15px,2.2vw,22px);color:#c9d8f7}
.display-counters{display:grid;grid-template-columns:repeat(auto-fit,minmax(min(300px,88vw),1fr));
  gap:20px;width:min(1240px,96vw);margin:20px 0 8px}
.display-counter{background:rgba(255,255,255,.10);border:2px solid rgba(246,202,77,.55);
  border-radius:24px;padding:22px 18px 26px}
.display-counter.idle{background:rgba(255,255,255,.04);border-color:rgba(255,255,255,.18)}
.display-counter .c-name{font-size:clamp(24px,4vw,42px);font-weight:800;color:#f6ca4d;line-height:1.3}
.display-counter.idle .c-name{color:#c9d8f7}
.display-counter .c-num{font-size:clamp(96px,17vw,210px);font-weight:800;line-height:1.05;color:#fff;
  font-variant-numeric:tabular-nums;text-shadow:0 6px 40px rgba(246,202,77,.35)}
.display-counter .c-available{font-size:clamp(44px,8vw,84px);font-weight:800;line-height:1.35;color:#f6ca4d}
.display-counter .c-svc{font-size:clamp(16px,2.4vw,24px);color:#c9d8f7;min-height:1.4em}
.serving-list{display:grid;gap:10px;margin-top:10px}
.serving-row{display:flex;align-items:center;gap:12px;flex-wrap:wrap;background:#fdf3d7;
  border:1px solid #eed488;border-radius:14px;padding:12px 14px}
.serving-row .n{font-size:28px;font-weight:800;color:var(--navy);min-width:52px;text-align:center}
.serving-row .who{font-weight:800}
.serving-row .meta{color:var(--muted);font-size:14px}
.serving-row .actions{margin-inline-start:auto}
.qr-actions{display:flex;gap:10px;flex-wrap:wrap;margin:14px 0}
.qr-actions .btn{width:auto;margin-top:0}
.poster{background:#fff;border:1px solid var(--border);border-radius:var(--radius);
  box-shadow:var(--shadow);padding:36px 24px;margin:14px auto;max-width:560px;text-align:center}
.poster .p-logo{width:min(360px,80vw);height:auto;display:block;margin:0 auto}
.poster .p-tagline{color:var(--muted);font-size:16px;margin-top:2px}
.poster .p-branch{font-size:24px;font-weight:800;margin-top:16px}
.poster .p-scan{font-size:20px;font-weight:700;color:var(--navy2);margin:10px 0 18px}
.poster .p-qr svg{width:min(340px,78vw);height:auto;display:block;margin:0 auto}
.poster .p-url{direction:ltr;font-weight:700;font-size:16px;color:var(--navy);
  margin-top:16px;word-break:break-all}
@media print{
  @page{size:A4 portrait;margin:12mm}
  body{background:#fff}
  .wrap,.wrap-wide{max-width:none;padding:0}
  header.top,footer.foot,nav.admin-nav,h1,.sub,.no-print{display:none!important}
  .poster{border:none;box-shadow:none;margin:0;max-width:none;padding:24mm 10mm}
  .poster .p-logo{width:95mm;max-width:90%}
  .poster .p-branch{font-size:32px}
  .poster .p-scan{font-size:26px}
  .poster .p-qr svg{width:150mm;max-width:90%}
  .poster .p-url{font-size:20px}
}
`;

// Bernasos visual identity logo (owner-supplied), white bg made transparent, embedded.
const LOGO_URI = 'data:image/png;base64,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';
const FAVICON_URI = 'data:image/png;base64,iVBORw0KGgoAAAANSUhEUgAAAGAAAABgCAMAAADVRocKAAAA/1BMVEUMIGkACV8SKncAEmYkO4IAVVVVI1VobqH/5cwAAKoqQIV/X3+ZmZn/AAD/fwD/f3///wAAAAD8/P0BGGoAAH4LJHNUZpzS1+Xl5+8AAFF4hrJGWZVod6gyR4mut9EADGOJlbuapcUmPIIAAFQAAlsbM3y7w9iirMrDydze4euQnMGBjbUABF1ZbKAAC2MAAVsAAP8AF2s8UY8ACGENJnQAP38BAD3HzuEAEWcJIXIhNn0EDGIAVapecaT///8AB2AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAABATd6OAAAAQHRSTlMXpMxZ6wMH8gUD2ggFAQQCAQD9/QL79vr7Lvj49/b5/ff49gj9+Pn5+fv59XD0ilMBrfVyzAQI/Ze49zAD+AFODhh63wAABnRJREFUeNrtWNd24zYQ5Xo32fSEIEFAaATYJapYxb3s//9VBgCp6pbYfuMc24cFuHf6gA7CT5ZgIBgIBoKBYCAYCAaCgeBU4ouLPP40gjg+vvhYgjwML0eLxWJkr88/nADgR/OzhGnGz+Yjd/+hBJdhMJeGIivUyOs8jM8/kiAPF5sJ2kmdrd9qxJsI4nAqCdoXKpYBmPUxBOCMuXCwRMhbyTyV2ozexBC8Qf3HL8xhiiiNIvhNHAWRi7dkU/A6/i8ev8kiKxhHKdaOkE8hEPE7CfIe31j0Elsj4E/iTZrnr9ZE8HJniMNg6dJHA64mNgzOjDRzbtJy+VpNBK+0htGZsUhtFMmxTyDlGCJc+TtuayL+PwS2dqfz26rH36YoA3j7U/tbUy7CF/IpeB5/tOQT1UFGt3tFgCMvuquJB/DTs0YET7r+p5+gdkvVAQoIbFdnlKhJ4lzkYp50fsqmzxpxQnB+73VZ9D4nqxSnLhBorIXERQGpmtp0tZL4/iSeDfYRQW4X5evlzZfS7aSVgHh2WeltqFiZlrorCqgJ0xvxCEVxH79IYFM6/zHPDCG19QnltnBxVKJDMbctpE9Pwb372NnIgxyGY0dw7rLyWmpFe2XL1Hu7QcdiS0JHHUVX2Fd8OXXjCKDiE4LY1uTiJlF7KDLFrqg0elqMp98ZURmW/LacWpL4130CR5ivz0Tfk8eV84/H9wEYG8ElF/V+21bYpxP8abcPrzS/Wbu5GncEeeebSecaajdmHHfquQojCU6LiItElmWy9SG62jKkcs92MlndLHLvlgDaJVTsZuubKsGyN93tpa5RQ7A7+yC6mGvfsRHJ0m5ZFHFF6I6DfbOjG3pZHP5Yria94Ua6nr8nVdeoeb+EKqi0Is1g8AjQSkZ4uxZjKerx1oH85kcYB+HX7dYxw6VYrVaZlLhMRMKTNhI+W7KdA2gJQEwnGeYyNXQCuDz5lmFbeektWCR1D0j4OgxGfRdrZrBCtkIY8cAi/iBmguuSjnnah7CpJ5OJUQZ0doFvDBR2lKY4EZxJZia1VsY5l9d9Io6CtavEhpVFkfbuSVM/G6PiwfZON/DHIuOCMQa5BKDltlYasMXvw94I2JtCO/GpYKbB3BpPWsFazQ6lbXXroL1HtzkMHc+Ig0MGMexEhA0Qqq6D6QR9ooAFI/mWhax+4SUVR4em3RXEIPx6dKaqTvZXqC70CwRJ0SGQMWBX0W4t2fwMBOUBAccWk+7hY4lMAY5ss2NmLEsICEq6cWRgAiES8Q7cWT4N8nLPInGFMBDMoqiLDBGIQDNyBFWvmWK9h1XdgL48JV3w6wrJwjUN6DbcmRDMzc51omhQiZEqVpYGgcEycio5AmJxFUE0lTvP2zeJI2jsgaNBHJK2sgW+cm6VwQaykLIK4iFg+BJLoIsqiexyhTIMeJYA1CjhWQsqUO8E4TyvAMYR3PLdI9BElk0qHIHVpoUXqrhNylQmML6aAiqGQ/+UMLX4qphBkLOER5md/zJZpY6AFRKaiQRqAVcwOzgvI/coKjn0Ymmt7ghYodx5CkNXw+BB4yauvStL6EOgljtJ1P6AEflTHZWu6oGM2OWy9Dvse3tuKvsYbCDGTYpnZaogd6grWwb9waacvRt3nzX2WjOMCaVVN0KpFX81pq2ixO6gDmXcVQNk0bVyJ890L3tRVmD1VMLzIrIpwZ+qzfKpSrmCOhitfIbRg+byTEkdrnpVFL6DiTbfUVemcl25gQynpka1RQSd4bHR1B0lJk2la9TYB1WFiFbwnsBxb1xpAoG0utZ1rRT8mXD4zIqD/I9lXzdsObXGi+9CZaqaiTpjmjRYEUm1rkTNKaokJRKSnSMlaaKSZlbBIFC8pYKJCbe6si9fp9fz6Xq99iMzDB/XGVNKsWz9+JeNvBCA1TSJGAuWERgmqNWiQhwxMEZD2iOd8IYKNDMCMd2yrOE1FfBhZdWj2e8HHwDu2JIv5vP5wk5/S6BbUwnV1ObKgJIGWeWJEBX5rqB1GNQiBm6kGjGqhaYGcQKWGqWQM2AaBhdxfAHSH1u2h9Y4vFy9ewKsLsPTo+P5/UV8cX8Ob26u3olPbv6Onz/8xn/eZe9jINndPy8Q2KBv+CzxMvM//e324bHsVsz45i6MX/w+sIF+j4TH+CdfOPHb/xP0lJzHr3+jxf9F8qP74b+OA8FAMBAMBAPBQDAQfJb8C3Vww228IbQJAAAAAElFTkSuQmCC';
const CHEV_SVG = `<svg width="22" height="22" viewBox="0 0 24 24" fill="none" aria-hidden="true">
<path d="M9 5l7 7-7 7" stroke="currentColor" stroke-width="2.4" stroke-linecap="round" stroke-linejoin="round"/></svg>`;

function layout(lang, title, body, opts = {}) {
  const other = lang === 'ar' ? 'en' : 'ar';
  const otherLabel = lang === 'ar' ? 'English' : 'عربي';
  const wrapClass = opts.wide ? 'wrap-wide' : 'wrap';
  return `<!DOCTYPE html>
<html lang="${lang}" dir="${STR[lang].dir}">
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<title>${esc(title)} | ${esc(brandName(lang))}</title>
<link rel="icon" type="image/png" href="${FAVICON_URI}">
<style>${CSS}</style>
</head>
<body>
<div class="${wrapClass}">
<header class="top">
  <div style="cursor:default">
    <img class="brand-logo" src="${LOGO_URI}" alt="${esc(brandName(lang))}">
    <div class="tagline">${esc(tagline(lang))}</div>
  </div>
  <a class="lang-switch" href="?lang=${other}">${otherLabel}</a>
</header>
${body}
<footer class="foot">${esc(brandName(lang))} — ${esc(t(lang, 'footer_note'))}</footer>
</div>
</body>
</html>`;
}

function adminLayout(lang, title, active, body, ctx) {
  const links = [
    ['/admin', 'overview'],
    ['/admin/branches', 'branches'],
    ['/admin/services', 'services'],
    ['/admin/employees', 'employees'],
    ['/admin/appointments', 'appointments'],
    ['/staff', 'staff_panel'],
    ['/admin/settings', 'settings'],
  ];
  const nav = links.map(([href, key]) =>
    `<a href="${href}" class="${active === key ? 'active' : ''}">${esc(t(lang, key))}</a>`).join('')
    + `<form class="inline-form" method="post" action="/admin/logout">${csrfField(ctx)}<button type="submit">${esc(t(lang, 'logout'))}</button></form>`;
  const inner = `<h1>${esc(t(lang, 'admin'))}</h1>
<p class="sub">${esc(t(lang, 'welcome'))}، ${esc(ctx.admin.username)}</p>
<nav class="admin-nav">${nav}</nav>
${body}`;
  return layout(lang, title, inner, { wide: true });
}

function staffLayout(lang, title, active, body, ctx) {
  const links = [
    ['/staff', 'queue_control'],
    ['/staff/appointments', 'appointments'],
    ['/staff/password', 'change_my_password'],
  ];
  if (ctx.admin) links.unshift(['/admin', 'admin']);
  const nav = links.map(([href, key]) =>
    `<a href="${href}" class="${active === key ? 'active' : ''}">${esc(t(lang, key))}</a>`).join('')
    + `<form class="inline-form" method="post" action="/admin/logout">${csrfField(ctx)}<button type="submit">${esc(t(lang, 'logout'))}</button></form>`;
  const inner = `<h1>${esc(t(lang, 'staff_panel'))}</h1>
<p class="sub">${esc(t(lang, 'welcome'))}، ${esc(ctx.user.name)}</p>
<nav class="admin-nav">${nav}</nav>
${body}`;
  return layout(lang, title, inner, { wide: true });
}

function forbiddenPage(ctx) {
  const { lang } = ctx;
  const body = `<div class="card" style="text-align:center">
<p style="font-size:18px;font-weight:800">${esc(t(lang, 'forbidden'))}</p>
<p><a class="btn btn-small" href="/staff">${esc(t(lang, 'go_staff_panel'))}</a></p>
</div>`;
  return layout(lang, '403', body);
}

function alertHtml(kind, msg) {
  if (!msg) return '';
  return `<div class="alert alert-${kind}">${esc(msg)}</div>`;
}
function flashFromQuery(lang, query) {
  if (query.ok === 'saved') return alertHtml('ok', t(lang, 'saved_ok'));
  if (query.ok === 'done') return alertHtml('ok', t(lang, 'done_ok'));
  if (query.err === 'busy') return alertHtml('warn', t(lang, 'err_already_serving'));
  if (query.err === 'notyours') return alertHtml('error', t(lang, 'err_not_your_ticket'));
  if (query.err === 'notfirst') return alertHtml('warn', t(lang, 'err_not_first'));
  return '';
}

// ---------- domain helpers ----------
async function getBranches() {
  return await dbAll('SELECT * FROM branches ORDER BY sort_order, id');
}
async function getBranch(id) {
  return await dbGet('SELECT * FROM branches WHERE id = ?', id);
}
async function getServices() {
  return await dbAll('SELECT * FROM services WHERE active = 1 ORDER BY sort_order, id');
}
async function getService(id) {
  return await dbGet('SELECT * FROM services WHERE id = ? AND active = 1', id);
}
async function getHours(branchId) {
  const rows = await dbAll('SELECT * FROM branch_hours WHERE branch_id = ?', branchId);
  const byDay = {};
  for (const r of rows) byDay[r.weekday] = r;
  return byDay;
}
// How often display/staff screens should refresh. Fast while the branch is
// open or customers are still waiting/being served; slow (up to 15 minutes,
// waking right at opening time) when closed and empty, so screens left open
// overnight let the free host sleep instead of draining its credit.
async function pollMsFor(branch, activeCount, fastMs) {
  if (activeCount > 0) return fastMs;
  const SLOW_MS = 15 * 60 * 1000; // > Railway's 5-10 min sleep window
  if (!branch.is_open) return SLOW_MS;
  const hours = await getHours(branch.id);
  const now = nowTZ();
  const nowMin = now.getHours() * 60 + now.getMinutes();
  const today = hours[now.getDay()];
  if (today && !today.is_closed) {
    const open = timeToMin(today.open_time);
    const close = timeToMin(today.close_time);
    if (close <= open) return fastMs; // overnight/degenerate hours: stay fast
    if (nowMin >= open && nowMin < close) return fastMs;
    if (nowMin < open) {
      const untilOpenMs = (open - nowMin) * 60000 - now.getSeconds() * 1000;
      return Math.min(SLOW_MS, Math.max(5000, untilOpenMs + 1000));
    }
  }
  // Closed for today (or a closed day): wake at the next opening, max 15 min.
  for (let d = 1; d <= 7; d++) {
    const h = hours[(now.getDay() + d) % 7];
    if (h && !h.is_closed && timeToMin(h.close_time) > timeToMin(h.open_time)) {
      const untilMs = ((d * 1440) - nowMin + timeToMin(h.open_time)) * 60000
        - now.getSeconds() * 1000;
      return Math.min(SLOW_MS, Math.max(5000, untilMs + 1000));
    }
  }
  return SLOW_MS;
}
async function waitingCount(branchId, day = todayStr()) {
  return (await dbGet("SELECT COUNT(*) AS c FROM tickets WHERE branch_id = ? AND day = ? AND status = 'waiting'", branchId, day)).c;
}
async function servingTickets(branchId, day = todayStr()) {
  return await dbAll("SELECT * FROM tickets WHERE branch_id = ? AND day = ? AND status = 'serving' ORDER BY number", branchId, day);
}
async function servingTicket(branchId, day = todayStr()) {
  const rows = await servingTickets(branchId, day);
  return rows[0] || null;
}
// Who is calling: an employee (own slot) or the admin (management slot,
// served_by_employee_id NULL + served_by 'الإدارة').
function callerIdentity(ctx) {
  if (ctx.user && ctx.user.role === 'employee') {
    return { employeeId: ctx.user.id, name: ctx.user.name };
  }
  return { employeeId: null, name: 'الإدارة' };
}
function isMyTicket(ctx, ticket) {
  if (!ticket) return false;
  if (ctx.user && ctx.user.role === 'employee') {
    return ticket.served_by_employee_id != null &&
      Number(ticket.served_by_employee_id) === Number(ctx.user.id);
  }
  return ticket.served_by_employee_id == null;
}
async function myServingTicket(ctx, day = todayStr()) {
  // One current customer per person, across branches.
  if (ctx.user && ctx.user.role === 'employee') {
    return await dbGet(
      "SELECT * FROM tickets WHERE day = ? AND status = 'serving' AND served_by_employee_id = ? ORDER BY number LIMIT 1",
      day, ctx.user.id);
  }
  return await dbGet(
    "SELECT * FROM tickets WHERE day = ? AND status = 'serving' AND served_by_employee_id IS NULL ORDER BY number LIMIT 1",
    day);
}
function servedByLabel(lang, ticket) {
  if (!ticket || !ticket.served_by) return '';
  return ticket.served_by === 'الإدارة' ? t(lang, 'management') : ticket.served_by;
}
// Where a ticket came from: customer self-booking, added manually by a
// staff member (walk-in), or pulled in from an advance appointment.
function sourceLabel(lang, ticket) {
  if (!ticket) return '';
  const who = ticket.added_by
    ? ' — ' + (ticket.added_by === 'الإدارة' ? t(lang, 'management') : ticket.added_by)
    : '';
  if (ticket.source === 'manual') return t(lang, 'source_manual') + who;
  if (ticket.source === 'appointment') return t(lang, 'source_appointment') + who;
  return t(lang, 'source_self');
}
async function returnEmployeeTicketToWaiting(employeeId) {
  // Disabled/deleted employee: his current customer goes back to the
  // waiting queue (ordered by number, so effectively at the front).
  await dbRun(`UPDATE tickets SET status = 'waiting', called_at = NULL,
       served_by = NULL, served_by_employee_id = NULL, finished_at = NULL
     WHERE status = 'serving' AND served_by_employee_id = ?`, employeeId);
}
async function ticketAhead(ticket) {
  if (ticket.status !== 'waiting') return 0;
  return (await dbGet("SELECT COUNT(*) AS c FROM tickets WHERE branch_id = ? AND day = ? AND status = 'waiting' AND number < ?", ticket.branch_id, ticket.day, ticket.number)).c;
}
async function createTicket(branch, service, mobile, opts = {}) {
  // Locked so two simultaneous bookings cannot take the same number.
  // opts: { customerName, source, addedBy, addedByEmployeeId } for walk-ins
  // added manually by staff (mobile may be empty then) and for tickets
  // pulled in from advance appointments. Duplicate-mobile protection only
  // applies when a mobile number was actually given.
  return withLock(async () => {
    const day = todayStr();
    if (mobile) {
      const existing = await dbGet(
        `SELECT * FROM tickets WHERE branch_id = ? AND day = ? AND mobile = ?
         AND status IN ('waiting','serving') ORDER BY id DESC LIMIT 1`,
        branch.id, day, mobile);
      if (existing) return { ticket: existing, duplicate: true };
    }
    const maxRow = await dbGet(
      'SELECT COALESCE(MAX(number), 0) AS m FROM tickets WHERE branch_id = ? AND day = ?',
      branch.id, day);
    const number = maxRow.m + 1;
    const token = newToken();
    const ticketId = await dbInsert(
      `INSERT INTO tickets (branch_id, service_id, service_name_ar, service_name_en, mobile, number, token, status, day, created_at, customer_name, source, added_by, added_by_employee_id)
       VALUES (?, ?, ?, ?, ?, ?, ?, 'waiting', ?, ?, ?, ?, ?, ?)`,
      branch.id, service.id, service.name_ar, service.name_en, mobile || '', number, token, day,
      new Date().toISOString(),
      opts.customerName || null, opts.source || 'self',
      opts.addedBy || null, opts.addedByEmployeeId != null ? opts.addedByEmployeeId : null);
    const ticket = await dbGet('SELECT * FROM tickets WHERE id = ?', ticketId);
    return { ticket, duplicate: false };
  });
}
async function slotsFor(branchId, dateStr) {
  const hours = (await getHours(branchId))[weekdayOf(dateStr)];
  if (!hours || hours.is_closed) return [];
  const start = timeToMin(hours.open_time);
  const end = timeToMin(hours.close_time);
  const taken = new Set(
    (await dbAll("SELECT time FROM appointments WHERE branch_id = ? AND date = ? AND status = 'booked'", branchId, dateStr)).map((r) => r.time)
  );
  const isToday = dateStr === todayStr();
  const now = nowTZ();
  const nowMin = now.getHours() * 60 + now.getMinutes();
  const slots = [];
  for (let m = start; m < end; m += 30) {
    const time = minToTime(m);
    slots.push({
      time,
      taken: taken.has(time),
      past: isToday && m <= nowMin,
    });
  }
  return slots;
}
function statusBadge(lang, isOpen) {
  return isOpen
    ? `<span class="badge badge-open"><span class="dot"></span>${esc(t(lang, 'open_now'))}</span>`
    : `<span class="badge badge-closed"><span class="dot"></span>${esc(t(lang, 'closed_now'))}</span>`;
}
function serviceOptions(lang, selectedId, services) {
  return `<option value="">${esc(t(lang, 'choose_service'))}</option>` +
    services.map((s) =>
      `<option value="${s.id}"${String(selectedId) === String(s.id) ? ' selected' : ''}>${esc(localName(s, lang))}</option>`
    ).join('');
}

// ---------- customer pages ----------
async function homePage(ctx) {
  const { lang } = ctx;
  const branches = await getBranches();
  const cards = (await Promise.all(branches.map(async (b) => {
    const waiting = b.is_open ? await waitingCount(b.id) : 0;
    const serving = b.is_open ? await servingTickets(b.id) : [];
    const meta = b.is_open
      ? `${esc(t(lang, 'waiting_count'))}: ${waiting}` +
        (serving.length ? ` · ${esc(t(lang, 'now_serving'))}: ${serving.map((x) => x.number).join(lang === 'en' ? ', ' : '، ')}` : '')
      : '';
    return `<a class="card branch-card" href="/branch/${b.id}">
      <span>
        <span class="name">${esc(localName(b, lang))}</span><br>
        ${statusBadge(lang, b.is_open)}
        ${meta ? `<div class="meta">${meta}</div>` : ''}
      </span>
      <span class="chev">${CHEV_SVG}</span>
    </a>`;
  }))).join('');
  const body = `<h1>${esc(t(lang, 'home_heading'))}</h1>
<p class="sub">${esc(t(lang, 'choose_branch'))}</p>
${cards}`;
  return layout(lang, t(lang, 'home_heading'), body);
}

async function branchPage(ctx, branch, opts = {}) {
  const { lang } = ctx;
  const hours = await getHours(branch.id);
  const todayWd = nowTZ().getDay();
  // order hours starting from today
  const order = [0, 1, 2, 3, 4, 5, 6].map((i) => (todayWd + i) % 7);
  const hoursRows = order.map((wd) => {
    const h = hours[wd];
    const isToday = wd === todayWd;
    const val = !h || h.is_closed
      ? esc(t(lang, 'closed_day'))
      : `${fmtTime12(h.open_time, lang)} – ${fmtTime12(h.close_time, lang)}`;
    return `<tr class="${isToday ? 'today' : ''}">
      <td>${esc(STR[lang].weekdays[wd])}${isToday ? `<span class="today-tag">${esc(t(lang, 'today'))}</span>` : ''}</td>
      <td style="text-align:end">${val}</td></tr>`;
  }).join('');
  const serving = await servingTickets(branch.id);
  const waiting = await waitingCount(branch.id);
  const form = branch.is_open
    ? `<form method="post" action="/branch/${branch.id}/book">
        <label for="service">${esc(t(lang, 'service'))}</label>
        <select id="service" name="service_id" required>${serviceOptions(lang, opts.serviceId, await getServices())}</select>
        <label for="mobile">${esc(t(lang, 'mobile'))}</label>
        <input id="mobile" name="mobile" type="tel" inputmode="tel" autocomplete="tel"
               placeholder="${esc(t(lang, 'mobile_hint'))}" value="${esc(opts.mobile || '')}" required>
        <div class="hint">${esc(t(lang, 'privacy_note'))}</div>
        <button class="btn" type="submit">${esc(t(lang, 'book_now'))}</button>
      </form>`
    : `${alertHtml('warn', t(lang, 'branch_closed_msg'))}
       <button class="btn" disabled>${esc(t(lang, 'book_now'))}</button>`;
  const body = `<p style="margin:14px 0 0"><a href="/">← ${esc(t(lang, 'back_branches'))}</a></p>
<h1>${esc(localName(branch, lang))}</h1>
<p>${statusBadge(lang, branch.is_open)}</p>
<div class="stats">
  <div class="stat"><div class="num">${serving.length ? serving.map((x) => x.number).join(lang === 'en' ? ', ' : '، ') : '—'}</div><div class="lbl">${esc(t(lang, 'now_serving'))}</div></div>
  <div class="stat"><div class="num">${waiting}</div><div class="lbl">${esc(t(lang, 'waiting_count'))}</div></div>
</div>
${alertHtml('error', opts.error)}
<div class="card">${form}</div>
<a class="btn btn-secondary" href="/branch/${branch.id}/appointments">${esc(t(lang, 'advance_link'))}</a>
<div class="card">
  <h3 style="margin-top:0">${esc(t(lang, 'opening_hours'))}</h3>
  <table class="hours">${hoursRows}</table>
</div>`;
  return layout(lang, localName(branch, lang), body);
}

async function bookTicketHandler(req, res, params, query, body, ctx) {
  const { lang } = ctx;
  const branch = await getBranch(Number(params.id));
  if (!branch) return sendHtml(res, 404, layout(lang, '404', `<div class="card">${esc(t(lang, 'err_not_found'))}</div>`));
  const service = await getService(Number(body.service_id));
  const mobile = normalizeMobile(body.mobile);
  let error = null;
  if (!branch.is_open) error = t(lang, 'err_branch_closed');
  else if (!service) error = t(lang, 'err_choose_service');
  else if (!mobile) error = t(lang, 'err_invalid_mobile');
  if (error) {
    return sendHtml(res, 400, await branchPage(ctx, branch, { error, serviceId: body.service_id, mobile: body.mobile }));
  }
  const { ticket, duplicate } = await createTicket(branch, service, mobile);
  return redirect(res, `/ticket/${ticket.token}${duplicate ? '?dup=1' : ''}`);
}

function ticketStateText(lang, ticket, ahead) {
  switch (ticket.status) {
    case 'waiting':
      return ahead === 0 ? t(lang, 'nobody_ahead') : t(lang, 'state_waiting');
    case 'serving': return t(lang, 'state_serving');
    case 'done': return t(lang, 'state_done');
    case 'noshow': return t(lang, 'state_noshow');
    case 'cancelled': return t(lang, 'state_cancelled');
    default: return '';
  }
}

async function ticketPage(ctx, ticket, query) {
  const { lang } = ctx;
  const branch = await getBranch(ticket.branch_id);
  const ahead = await ticketAhead(ticket);
  const serving = await servingTickets(ticket.branch_id, ticket.day);
  const serviceName = lang === 'en' ? (ticket.service_name_en || ticket.service_name_ar) : ticket.service_name_ar;
  const active = ticket.status === 'waiting' || ticket.status === 'serving';
  const body = `<p style="margin:14px 0 0"><a href="/branch/${branch.id}">← ${esc(t(lang, 'back_branch'))}</a></p>
${query.dup ? alertHtml('warn', t(lang, 'duplicate_note')) : ''}
<div class="card ticket ${ticket.status === 'serving' ? 'serving' : ''}" id="ticketCard">
  <div class="lbl">${esc(t(lang, 'your_number'))}</div>
  <div class="big" id="ticketNumber">${ticket.number}</div>
  <div class="state" id="ticketState">${esc(ticketStateText(lang, ticket, ahead))}</div>
  <div class="hint" id="servedByLine" style="font-size:16px;font-weight:800;color:var(--navy)">${ticket.status === 'serving' && ticket.served_by ? `${esc(t(lang, 'serving_you'))}: ${esc(servedByLabel(lang, ticket))}` : ''}</div>
</div>
<div class="stats">
  <div class="stat"><div class="num" id="aheadNum">${ticket.status === 'waiting' ? ahead : '—'}</div>
    <div class="lbl">${esc(t(lang, 'people_ahead'))}</div></div>
  <div class="stat"><div class="num" id="servingNum">${serving.length ? serving.map((x) => x.number).join(lang === 'en' ? ', ' : '، ') : '—'}</div>
    <div class="lbl">${esc(t(lang, 'now_serving'))}</div></div>
</div>
<div class="card">
  <div class="kv"><span class="k">${esc(t(lang, 'branch'))}</span><span class="v">${esc(localName(branch, lang))}</span></div>
  <div class="kv"><span class="k">${esc(t(lang, 'service'))}</span><span class="v">${esc(serviceName)}</span></div>
  <div class="kv"><span class="k">${esc(t(lang, 'mobile'))}</span><span class="v" dir="ltr">${ticket.mobile ? esc(ticket.mobile) : '—'}</span></div>
</div>
${active ? `<p class="sub" style="text-align:center">${esc(t(lang, 'keep_page'))}</p>` : ''}
${ticket.status === 'waiting' ? `
<form method="post" action="/ticket/${esc(ticket.token)}/cancel"
      onsubmit="return confirm(${JSON.stringify(t(lang, 'confirm_cancel'))})">
  <button class="btn btn-secondary" type="submit">${esc(t(lang, 'cancel_booking'))}</button>
</form>` : ''}
<script>
(function(){
  var token = ${JSON.stringify(ticket.token)};
  var lastStatus = ${JSON.stringify(ticket.status)};
  var strings = ${JSON.stringify({
    waiting: t(lang, 'state_waiting'), nobody: t(lang, 'nobody_ahead'),
    serving: t(lang, 'state_serving'), done: t(lang, 'state_done'),
    noshow: t(lang, 'state_noshow'), cancelled: t(lang, 'state_cancelled'),
    servingYou: t(lang, 'serving_you'), sep: lang === 'en' ? ', ' : '، ',
  })};
  function beep(){
    try{
      var AC = window.AudioContext || window.webkitAudioContext;
      if(!AC) return;
      var ac = new AC(), o = ac.createOscillator(), g = ac.createGain();
      o.connect(g); g.connect(ac.destination);
      o.frequency.value = 880; g.gain.value = 0.15;
      o.start(); o.stop(ac.currentTime + 0.5);
    }catch(e){}
    if(navigator.vibrate) navigator.vibrate([200,100,200]);
  }
  function poll(){
    fetch('/api/ticket/' + token).then(function(r){ return r.json(); }).then(function(d){
      if(!d || !d.status) return;
      document.getElementById('aheadNum').textContent = d.status === 'waiting' ? d.ahead : '—';
      var nums = d.nowServingNumbers && d.nowServingNumbers.length ? d.nowServingNumbers
        : (d.nowServing != null ? [d.nowServing] : []);
      document.getElementById('servingNum').textContent = nums.length ? nums.join(strings.sep) : '—';
      document.getElementById('servedByLine').textContent =
        (d.status === 'serving' && d.servedBy) ? strings.servingYou + ': ' + d.servedBy : '';
      var stateEl = document.getElementById('ticketState');
      if(d.status === 'waiting') stateEl.textContent = d.ahead === 0 ? strings.nobody : strings.waiting;
      else stateEl.textContent = strings[d.status] || '';
      document.getElementById('ticketCard').classList.toggle('serving', d.status === 'serving');
      if(d.status !== lastStatus){
        if(d.status === 'serving') beep();
        lastStatus = d.status;
        if(d.status === 'done' || d.status === 'noshow' || d.status === 'cancelled'){
          setTimeout(function(){ location.reload(); }, 800);
        }
      }
    }).catch(function(){});
  }
  if(lastStatus === 'waiting' || lastStatus === 'serving') setInterval(poll, 5000);
})();
</script>`;
  return layout(lang, `${t(lang, 'your_number')} ${ticket.number}`, body);
}

async function appointmentsPage(ctx, branch, opts = {}) {
  const { lang } = ctx;
  const today = todayStr();
  const maxDate = addDays(today, 7);
  const dateVal = opts.date || addDays(today, 1);
  const body = `<p style="margin:14px 0 0"><a href="/branch/${branch.id}">← ${esc(t(lang, 'back_branch'))}</a></p>
<h1>${esc(t(lang, 'appt_title'))}</h1>
<p class="sub">${esc(localName(branch, lang))} — ${esc(t(lang, 'appt_intro'))}</p>
${alertHtml('error', opts.error)}
<div class="card">
<form method="post" action="/branch/${branch.id}/appointments">
  <label for="service">${esc(t(lang, 'service'))}</label>
  <select id="service" name="service_id" required>${serviceOptions(lang, opts.serviceId, await getServices())}</select>
  <label for="date">${esc(t(lang, 'date'))}</label>
  <input id="date" name="date" type="date" min="${today}" max="${maxDate}" value="${esc(dateVal)}" required>
  <label>${esc(t(lang, 'time'))}</label>
  <div id="slots" class="slots"><span class="hint">…</span></div>
  <label for="mobile">${esc(t(lang, 'mobile'))}</label>
  <input id="mobile" name="mobile" type="tel" inputmode="tel" autocomplete="tel"
         placeholder="${esc(t(lang, 'mobile_hint'))}" value="${esc(opts.mobile || '')}" required>
  <div class="hint">${esc(t(lang, 'privacy_note'))}</div>
  <button class="btn" type="submit">${esc(t(lang, 'confirm_appt'))}</button>
</form>
</div>
<div class="card">
  <h3 style="margin-top:0">${esc(t(lang, 'appt_rules_title'))}</h3>
  <ul class="rules">
    <li>${esc(t(lang, 'appt_rule1'))}</li>
    <li>${esc(t(lang, 'appt_rule2'))}</li>
    <li>${esc(t(lang, 'appt_rule3'))}</li>
  </ul>
</div>
<script>
(function(){
  var branchId = ${branch.id};
  var lang = ${JSON.stringify(lang)};
  var noSlots = ${JSON.stringify(t(lang, 'no_slots'))};
  var dateInput = document.getElementById('date');
  var slotsEl = document.getElementById('slots');
  function fmt(time){
    var p = time.split(':'), h = +p[0], m = p[1];
    if(lang === 'en'){ var s = h >= 12 ? 'PM' : 'AM'; return (h % 12 || 12) + ':' + m + ' ' + s; }
    return (h % 12 || 12) + ':' + m + ' ' + (h >= 12 ? 'م' : 'ص');
  }
  function load(){
    var date = dateInput.value;
    if(!date){ slotsEl.innerHTML = ''; return; }
    slotsEl.innerHTML = '<span class="hint">…</span>';
    fetch('/api/branch/' + branchId + '/slots?date=' + encodeURIComponent(date))
      .then(function(r){ return r.json(); })
      .then(function(d){
        if(!d.slots || !d.slots.length){ slotsEl.innerHTML = '<span class="hint">' + noSlots + '</span>'; return; }
        slotsEl.innerHTML = d.slots.map(function(s){
          var dis = (s.taken || s.past) ? ' disabled' : '';
          return '<label class="slot"><input type="radio" name="time" value="' + s.time + '"' + dis + ' required>' +
                 '<span>' + fmt(s.time) + '</span></label>';
        }).join('');
      })
      .catch(function(){ slotsEl.innerHTML = '<span class="hint">' + noSlots + '</span>'; });
  }
  dateInput.addEventListener('change', load);
  load();
})();
</script>`;
  return layout(lang, t(lang, 'appt_title'), body);
}

async function bookAppointmentHandler(req, res, params, query, body, ctx) {
  const { lang } = ctx;
  const branch = await getBranch(Number(params.id));
  if (!branch) return sendHtml(res, 404, layout(lang, '404', `<div class="card">${esc(t(lang, 'err_not_found'))}</div>`));
  const service = await getService(Number(body.service_id));
  const mobile = normalizeMobile(body.mobile);
  const date = String(body.date || '');
  const time = String(body.time || '');
  const today = todayStr();
  const fail = async (error) => sendHtml(res, 400, await appointmentsPage(ctx, branch, {
    error, serviceId: body.service_id, mobile: body.mobile, date: date || undefined,
  }));

  if (!service) return fail(t(lang, 'err_choose_service'));
  if (!mobile) return fail(t(lang, 'err_invalid_mobile'));
  if (!/^\d{4}-\d{2}-\d{2}$/.test(date) || date < today || date > addDays(today, 7)) {
    return fail(t(lang, 'err_date_range'));
  }
  // Locked so two simultaneous bookings cannot take the same slot/number.
  return withLock(async () => {
    const slot = (await slotsFor(branch.id, date)).find((s) => s.time === time);
    if (!slot) return fail(t(lang, 'err_slot_taken'));
    if (slot.past) return fail(t(lang, 'err_time_past'));
    if (slot.taken) return fail(t(lang, 'err_slot_taken'));
    const upcoming = (await dbGet(
      "SELECT COUNT(*) AS c FROM appointments WHERE mobile = ? AND status = 'booked' AND date >= ?",
      mobile, today)).c;
    if (upcoming >= 3) return fail(t(lang, 'err_max_appt'));

    const maxRow = await dbGet(
      'SELECT COALESCE(MAX(number), 0) AS m FROM appointments WHERE branch_id = ? AND date = ?',
      branch.id, date);
    const token = newToken();
    await dbRun(
      `INSERT INTO appointments (branch_id, service_id, service_name_ar, service_name_en, mobile, date, time, number, token, status, created_at)
       VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, 'booked', ?)`,
      branch.id, service.id, service.name_ar, service.name_en, mobile, date, time,
      maxRow.m + 1, token, new Date().toISOString());
    return redirect(res, `/appointment/${token}`);
  });
}

async function appointmentPage(ctx, appt) {
  const { lang } = ctx;
  const branch = await getBranch(appt.branch_id);
  const serviceName = lang === 'en' ? (appt.service_name_en || appt.service_name_ar) : appt.service_name_ar;
  let stateHtml = '';
  if (appt.status === 'booked') stateHtml = alertHtml('ok', t(lang, 'appt_confirmed') + ' — ' + t(lang, 'appt_rule3'));
  else if (appt.status === 'cancelled') stateHtml = alertHtml('warn', t(lang, 'appt_cancelled'));
  else if (appt.status === 'arrived') stateHtml = alertHtml('ok', t(lang, 'appt_arrived'));
  const body = `<p style="margin:14px 0 0"><a href="/branch/${branch.id}">← ${esc(t(lang, 'back_branch'))}</a></p>
${stateHtml}
<div class="card ticket">
  <div class="lbl">${esc(t(lang, 'appt_number'))}</div>
  <div class="big">${appt.number}</div>
</div>
<div class="card">
  <div class="kv"><span class="k">${esc(t(lang, 'branch'))}</span><span class="v">${esc(localName(branch, lang))}</span></div>
  <div class="kv"><span class="k">${esc(t(lang, 'service'))}</span><span class="v">${esc(serviceName)}</span></div>
  <div class="kv"><span class="k">${esc(t(lang, 'date'))}</span><span class="v">${esc(fmtDate(appt.date, lang))}</span></div>
  <div class="kv"><span class="k">${esc(t(lang, 'time'))}</span><span class="v">${esc(fmtTime12(appt.time, lang))}</span></div>
  <div class="kv"><span class="k">${esc(t(lang, 'mobile'))}</span><span class="v" dir="ltr">${esc(appt.mobile)}</span></div>
</div>
${appt.status === 'booked' ? `
<form method="post" action="/appointment/${esc(appt.token)}/cancel"
      onsubmit="return confirm(${JSON.stringify(t(lang, 'confirm_cancel'))})">
  <button class="btn btn-secondary" type="submit">${esc(t(lang, 'cancel_booking'))}</button>
</form>` : ''}`;
  return layout(lang, t(lang, 'appt_title'), body);
}

function displayPage(ctx, branch) {
  const { lang } = ctx;
  return `<!DOCTYPE html>
<html lang="${lang}" dir="${STR[lang].dir}">
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<title>${esc(t(lang, 'display_screen'))} | ${esc(localName(branch, lang))}</title>
<link rel="icon" type="image/png" href="${FAVICON_URI}">
<style>${CSS}</style>
</head>
<body>
<div class="display-body">
  <img class="display-logo" src="${LOGO_URI}" alt="${esc(brandName(lang))}">
  <div class="display-branch">${esc(localName(branch, lang))}</div>
  <div class="display-lbl">${esc(t(lang, 'now_serving'))}</div>
  <div class="display-counters" id="counterGrid"><div class="display-num">—</div></div>
  <div class="display-next" id="nextNums"></div>
</div>
<script>
(function(){
  var branchId = ${branch.id};
  var nextLabel = ${JSON.stringify(t(lang, 'next_numbers'))};
  var counterLabel = ${JSON.stringify(t(lang, 'counter'))};
  var availableLabel = ${JSON.stringify(t(lang, 'counter_available'))};
  var busyLabel = ${JSON.stringify(t(lang, 'counter_busy'))};
  function escHtml(x){ return String(x == null ? '' : x).replace(/[&<>"']/g, function(c){
    return {'&':'&amp;','<':'&lt;','>':'&gt;','"':'&quot;',"'":'&#39;'}[c]; }); }
  var timer = null;
  function schedule(ms){
    clearTimeout(timer);
    timer = setTimeout(poll, ms || 4000);
  }
  function poll(){
    if (document.hidden) { schedule(60000); return; }
    fetch('/api/display/' + branchId).then(function(r){ return r.json(); }).then(function(d){
      var grid = document.getElementById('counterGrid');
      var counters = d.counters && d.counters.length ? d.counters
        : (d.serving || []).map(function(x){
            return { name: x.servedBy || '', number: x.number, service: x.service, state: 'serving' };
          });
      if(counters.length){
        grid.innerHTML = counters.map(function(c){
          var idle = c.number == null;
          return '<div class="display-counter' + (idle ? ' idle' : '') + '">' +
            '<div class="c-name">' + escHtml(counterLabel + ' ' + c.name) + '</div>' +
            (idle
              ? '<div class="c-available">' + escHtml(c.state === 'busy' ? busyLabel : availableLabel) + '</div>'
              : '<div class="c-num">' + c.number + '</div>') +
            '<div class="c-svc">' + escHtml(c.service || '') + '</div></div>';
        }).join('');
      } else {
        grid.innerHTML = '<div class="display-num">—</div>';
      }
      var el = document.getElementById('nextNums');
      if(d.next && d.next.length){
        el.innerHTML = nextLabel + ': ' + d.next.map(function(n){ return '<b>' + n + '</b>'; }).join('');
      } else el.innerHTML = '';
      schedule(d.pollMs);
    }).catch(function(){ schedule(15000); });
  }
  document.addEventListener('visibilitychange', function(){
    if (!document.hidden) poll();
  });
  poll();
})();
</script>
</body>
</html>`;
}

// ---------- admin pages ----------
async function requireAdmin(req, res, ctx) {
  if (ctx.admin) return true;
  if (ctx.user) { // logged-in employee: hard server-side rejection
    sendHtml(res, 403, forbiddenPage(ctx));
    return false;
  }
  redirect(res, await adminExists() ? '/admin/login' : '/admin/setup');
  return false;
}
async function requireStaff(req, res, ctx) {
  if (ctx.user) return true;
  redirect(res, await adminExists() ? '/admin/login' : '/admin/setup');
  return false;
}
function requireBranchScope(req, res, ctx, branchId) {
  if (canAccessBranch(ctx, branchId)) return true;
  sendHtml(res, 403, forbiddenPage(ctx));
  return false;
}
function guardCsrf(req, res, ctx, body) {
  if (checkCsrf(ctx, body)) return true;
  sendHtml(res, 403, layout(ctx.lang, '403', `<div class="card">${esc(t(ctx.lang, 'err_not_found'))}</div>`));
  return false;
}

function setupPage(ctx, error) {
  const { lang } = ctx;
  const body = `<h1>${esc(t(lang, 'admin_setup'))}</h1>
<p class="sub">${esc(t(lang, 'admin_setup_intro'))}</p>
${alertHtml('error', error)}
<div class="card">
<form method="post" action="/admin/setup">
  <label for="username">${esc(t(lang, 'username'))}</label>
  <input id="username" name="username" type="text" autocomplete="username" required>
  <label for="password">${esc(t(lang, 'password'))}</label>
  <input id="password" name="password" type="password" autocomplete="new-password" required>
  <label for="password2">${esc(t(lang, 'password_confirm'))}</label>
  <input id="password2" name="password2" type="password" autocomplete="new-password" required>
  <button class="btn" type="submit">${esc(t(lang, 'create_account'))}</button>
</form>
</div>`;
  return layout(lang, t(lang, 'admin_setup'), body);
}

function loginPage(ctx, error) {
  const { lang } = ctx;
  const body = `<h1>${esc(t(lang, 'login_title'))}</h1>
${alertHtml('error', error)}
<div class="card">
<form method="post" action="/admin/login">
  <label for="username">${esc(t(lang, 'username'))}</label>
  <input id="username" name="username" type="text" autocomplete="username" required>
  <label for="password">${esc(t(lang, 'password'))}</label>
  <input id="password" name="password" type="password" autocomplete="current-password" required>
  <button class="btn" type="submit">${esc(t(lang, 'login_btn'))}</button>
</form>
</div>`;
  return layout(lang, t(lang, 'login_title'), body);
}

function setSessionCookie(req, principal) {
  return cookieHeader('session', signSession(principal), {
    maxAge: 7 * 24 * 3600,
    secure: isHttps(req),
  });
}

async function setupHandler(req, res, params, query, body, ctx) {
  const { lang } = ctx;
  if (await adminExists()) return redirect(res, '/admin/login');
  const username = String(body.username || '').trim();
  const password = String(body.password || '');
  const password2 = String(body.password2 || '');
  if (username.length < 3) return sendHtml(res, 400, setupPage(ctx, t(lang, 'err_username_short')));
  if (password.length < 8) return sendHtml(res, 400, setupPage(ctx, t(lang, 'err_password_short')));
  if (password !== password2) return sendHtml(res, 400, setupPage(ctx, t(lang, 'err_password_mismatch')));
  const { salt, hash } = hashPassword(password);
  const adminId = await dbInsert(
    'INSERT INTO admins (username, password_hash, salt, created_at) VALUES (?, ?, ?, ?)',
    username, hash, salt, new Date().toISOString());
  const principal = { role: 'admin', id: adminId, session_version: 1 };
  return redirect(res, '/admin', [setSessionCookie(req, principal)]);
}

async function loginHandler(req, res, params, query, body, ctx) {
  const { lang } = ctx;
  if (!await adminExists()) return redirect(res, '/admin/setup');
  const ip = (req.headers['x-forwarded-for'] || req.socket.remoteAddress || 'unknown')
    .toString().split(',')[0].trim();
  const attempt = await dbGet('SELECT * FROM login_attempts WHERE ip = ?', ip);
  if (attempt && attempt.locked_until > Date.now()) {
    return sendHtml(res, 429, loginPage(ctx, t(lang, 'err_locked')));
  }
  const username = String(body.username || '').trim();
  const password = String(body.password || '');
  const admin = await dbGet('SELECT * FROM admins WHERE username = ? COLLATE NOCASE', username);
  let principal = null;
  if (admin && verifyPassword(password, admin.salt, admin.password_hash)) {
    principal = { role: 'admin', id: admin.id, session_version: 1 };
  } else {
    const emp = await dbGet('SELECT * FROM employees WHERE username = ? COLLATE NOCASE', username);
    if (emp && emp.active && verifyPassword(password, emp.salt, emp.password_hash)) {
      principal = { role: 'employee', id: emp.id, session_version: emp.session_version };
    }
  }
  if (!principal) {
    const fails = (attempt ? attempt.fails : 0) + 1;
    const lockedUntil = fails >= 5 ? Date.now() + 15 * 60 * 1000 : 0;
    await dbRun(`INSERT INTO login_attempts (ip, fails, locked_until) VALUES (?, ?, ?)
       ON CONFLICT(ip) DO UPDATE SET fails = excluded.fails, locked_until = excluded.locked_until`, ip, fails >= 5 ? 0 : fails, lockedUntil);
    await new Promise((r) => setTimeout(r, 600));
    return sendHtml(res, 401, loginPage(ctx, lockedUntil ? t(lang, 'err_locked') : t(lang, 'err_bad_login')));
  }
  await dbRun('DELETE FROM login_attempts WHERE ip = ?', ip);
  const landing = principal.role === 'admin' ? '/admin' : '/staff';
  return redirect(res, landing, [setSessionCookie(req, principal)]);
}

async function dashboardPage(ctx, query) {
  const { lang } = ctx;
  const today = todayStr();
  const branches = await getBranches();
  let totalWaiting = 0, totalTickets = 0, totalAppts = 0;
  const rows = (await Promise.all(branches.map(async (b) => {
    const waiting = await waitingCount(b.id, today);
    const serving = await servingTickets(b.id, today);
    const tickets = (await dbGet(
      'SELECT COUNT(*) AS c FROM tickets WHERE branch_id = ? AND day = ?',
      b.id, today)).c;
    const appts = (await dbGet(
      "SELECT COUNT(*) AS c FROM appointments WHERE branch_id = ? AND date = ? AND status = 'booked'",
      b.id, today)).c;
    totalWaiting += waiting; totalTickets += tickets; totalAppts += appts;
    return `<tr>
      <td><b>${esc(localName(b, lang))}</b><br>${statusBadge(lang, b.is_open)}</td>
      <td>${waiting}</td>
      <td>${serving.length ? serving.map((x) => `<b>${x.number}</b>${x.served_by ? ` ← ${esc(servedByLabel(lang, x))}` : ''}`).join('<br>') : '—'}</td>
      <td>${tickets}</td>
      <td>${appts}</td>
      <td>
        <div class="row-flex">
          <a class="btn btn-small" href="/admin/queue/${b.id}">${esc(t(lang, 'queue_control'))}</a>
          <form class="inline-form" method="post" action="/admin/branches/${b.id}/toggle">
            ${csrfField(ctx)}
            <button class="btn btn-small btn-secondary" type="submit">${esc(b.is_open ? t(lang, 'close_branch') : t(lang, 'open_branch'))}</button>
          </form>
          <a class="btn btn-small btn-secondary" href="/display/${b.id}" target="_blank">${esc(t(lang, 'display_screen'))}</a>
        </div>
      </td>
    </tr>`;
  }))).join('');
  const body = `${flashFromQuery(lang, query)}
<div class="stats">
  <div class="stat"><div class="num">${totalWaiting}</div><div class="lbl">${esc(t(lang, 'total_waiting'))}</div></div>
  <div class="stat"><div class="num">${totalTickets}</div><div class="lbl">${esc(t(lang, 'tickets_today'))}</div></div>
  <div class="stat"><div class="num">${totalAppts}</div><div class="lbl">${esc(t(lang, 'appts_today'))}</div></div>
</div>
<div class="card table-scroll">
<table class="data">
<tr><th>${esc(t(lang, 'branch'))}</th><th>${esc(t(lang, 'waiting_count'))}</th>
<th>${esc(t(lang, 'now_serving'))}</th><th>${esc(t(lang, 'tickets_today'))}</th>
<th>${esc(t(lang, 'appts_today'))}</th><th></th></tr>
${rows}
</table>
</div>
<div class="card">
<h3 style="margin-top:0">${esc(t(lang, 'qr_all_branches'))}</h3>
<p class="sub" style="margin-bottom:0">${esc(t(lang, 'qr_hint_all'))}</p>
<div class="qr-actions">
  <a class="btn btn-yellow" href="/admin/qr">${esc(t(lang, 'qr_all_branches'))}</a>
</div>
</div>`;
  return adminLayout(lang, t(lang, 'overview'), 'overview', body, ctx);
}

async function branchesAdminPage(ctx, query) {
  const { lang } = ctx;
  const branches = await getBranches();
  const rows = branches.map((b) => `<tr>
    <td><b>${esc(b.name_ar)}</b>${b.name_en ? `<br><span class="hint">${esc(b.name_en)}</span>` : ''}</td>
    <td>${statusBadge(lang, b.is_open)}</td>
    <td>${b.sort_order}</td>
    <td><div class="row-flex">
      <a class="btn btn-small btn-yellow" href="/admin/branches/${b.id}/qr">${esc(t(lang, 'qr_booking'))}</a>
      <a class="btn btn-small btn-secondary" href="/admin/branches/${b.id}/edit">${esc(t(lang, 'edit'))}</a>
      <form class="inline-form" method="post" action="/admin/branches/${b.id}/toggle">
        ${csrfField(ctx)}
        <button class="btn btn-small btn-secondary" type="submit">${esc(b.is_open ? t(lang, 'close_branch') : t(lang, 'open_branch'))}</button>
      </form>
      <form class="inline-form" method="post" action="/admin/branches/${b.id}/delete"
            onsubmit="return confirm(${JSON.stringify(t(lang, 'confirm_delete_branch'))})">
        ${csrfField(ctx)}
        <button class="btn btn-small btn-danger" type="submit">${esc(t(lang, 'del'))}</button>
      </form>
    </div></td>
  </tr>`).join('');
  const body = `${flashFromQuery(lang, query)}
<div class="card table-scroll">
<table class="data">
<tr><th>${esc(t(lang, 'branch'))}</th><th></th><th>${esc(t(lang, 'sort_order'))}</th><th></th></tr>
${rows}
</table>
</div>
<div class="card">
<h3 style="margin-top:0">${esc(t(lang, 'add_branch'))}</h3>
<form method="post" action="/admin/branches">
  ${csrfField(ctx)}
  <div class="grid2">
    <div><label>${esc(t(lang, 'branch_name_ar'))}</label>
    <input type="text" name="name_ar" required></div>
    <div><label>${esc(t(lang, 'branch_name_en'))}</label>
    <input type="text" name="name_en"></div>
  </div>
  <label>${esc(t(lang, 'sort_order'))}</label>
  <input type="number" name="sort_order" value="${branches.length + 1}">
  <button class="btn" type="submit">${esc(t(lang, 'add'))}</button>
</form>
</div>`;
  return adminLayout(lang, t(lang, 'branches'), 'branches', body, ctx);
}

async function branchEditPage(ctx, branch, query) {
  const { lang } = ctx;
  const hours = await getHours(branch.id);
  const hourRows = [0, 1, 2, 3, 4, 5, 6].map((wd) => {
    const h = hours[wd] || { open_time: '09:00', close_time: '23:59', is_closed: 0 };
    return `<tr>
      <td><b>${esc(STR[lang].weekdays[wd])}</b></td>
      <td><input type="time" name="open_${wd}" value="${esc(h.open_time)}"></td>
      <td><input type="time" name="close_${wd}" value="${esc(h.close_time)}"></td>
      <td><label style="margin:0;font-weight:600">
        <input type="checkbox" name="closed_${wd}" value="1"${h.is_closed ? ' checked' : ''}>
        ${esc(t(lang, 'closed_day'))}</label></td>
    </tr>`;
  }).join('');
  const body = `${flashFromQuery(lang, query)}
<div class="card">
<h3 style="margin-top:0">${esc(t(lang, 'edit_branch'))}: ${esc(localName(branch, lang))}</h3>
<form method="post" action="/admin/branches/${branch.id}">
  ${csrfField(ctx)}
  <div class="grid2">
    <div><label>${esc(t(lang, 'branch_name_ar'))}</label>
    <input type="text" name="name_ar" value="${esc(branch.name_ar)}" required></div>
    <div><label>${esc(t(lang, 'branch_name_en'))}</label>
    <input type="text" name="name_en" value="${esc(branch.name_en)}"></div>
  </div>
  <div class="grid2">
    <div><label>${esc(t(lang, 'sort_order'))}</label>
    <input type="number" name="sort_order" value="${branch.sort_order}"></div>
    <div><label>${esc(t(lang, 'open'))} / ${esc(t(lang, 'closed'))}</label>
    <select name="is_open">
      <option value="1"${branch.is_open ? ' selected' : ''}>${esc(t(lang, 'open_now'))}</option>
      <option value="0"${!branch.is_open ? ' selected' : ''}>${esc(t(lang, 'closed_now'))}</option>
    </select></div>
  </div>
  <h3>${esc(t(lang, 'opening_hours'))}</h3>
  <div class="table-scroll"><table class="data">
    <tr><th></th><th>${esc(t(lang, 'open'))}</th><th>${esc(t(lang, 'closed'))}</th><th></th></tr>
    ${hourRows}
  </table></div>
  <button class="btn" type="submit">${esc(t(lang, 'save'))}</button>
</form>
</div>
<p><a href="/admin/branches">← ${esc(t(lang, 'branches'))}</a></p>`;
  return adminLayout(lang, t(lang, 'edit_branch'), 'branches', body, ctx);
}

// ---------- QR booking poster (admin) ----------
// heading: branch name, or the all-branches label. url: absolute booking URL.
// downloadBase: route prefix serving .png / .svg downloads of the same code.
function qrPage(ctx, { heading, url, downloadBase, hint, backHref, backLabel, activeNav }) {
  const { lang } = ctx;
  const body = `<div class="no-print">
<p class="sub">${esc(hint)}</p>
<div class="qr-actions">
  <button class="btn btn-yellow" type="button" onclick="window.print()">${esc(t(lang, 'qr_print_poster'))}</button>
  <a class="btn btn-secondary" href="${downloadBase}.png">${esc(t(lang, 'qr_download_png'))}</a>
  <a class="btn btn-secondary" href="${downloadBase}.svg">${esc(t(lang, 'qr_download_svg'))}</a>
</div>
<p class="hint">${esc(t(lang, 'qr_domain_note'))}</p>
</div>
<div class="poster">
  <img class="p-logo" src="${LOGO_URI}" alt="${esc(brandName(lang))}">
  ${tagline(lang) ? `<div class="p-tagline">${esc(tagline(lang))}</div>` : ''}
  <div class="p-branch">${esc(heading)}</div>
  <div class="p-scan">${esc(t(lang, 'qr_scan'))}</div>
  <div class="p-qr">${qrSvg(url)}</div>
  <div class="p-url">${esc(url)}</div>
</div>
<p class="no-print"><a href="${backHref}">← ${esc(backLabel)}</a></p>`;
  return adminLayout(lang, heading, activeNav, body, ctx);
}

async function servicesAdminPage(ctx, query) {
  const { lang } = ctx;
  const services = await dbAll('SELECT * FROM services ORDER BY sort_order, id');
  const rows = services.map((s) => `<tr>
    <td>
      <form method="post" action="/admin/services/${s.id}">
        ${csrfField(ctx)}
        <div class="row-flex">
          <input class="grow" type="text" name="name_ar" value="${esc(s.name_ar)}" required
                 aria-label="${esc(t(lang, 'service_name_ar'))}">
          <input class="grow" type="text" name="name_en" value="${esc(s.name_en)}"
                 aria-label="${esc(t(lang, 'service_name_en'))}">
          <input type="number" name="sort_order" value="${s.sort_order}" style="width:80px"
                 aria-label="${esc(t(lang, 'sort_order'))}">
          <button class="btn btn-small" type="submit">${esc(t(lang, 'save'))}</button>
        </div>
      </form>
    </td>
    <td>
      <form class="inline-form" method="post" action="/admin/services/${s.id}/delete"
            onsubmit="return confirm(${JSON.stringify(t(lang, 'confirm_delete_service'))})">
        ${csrfField(ctx)}
        <button class="btn btn-small btn-danger" type="submit">${esc(t(lang, 'del'))}</button>
      </form>
    </td>
  </tr>`).join('');
  const body = `${flashFromQuery(lang, query)}
<div class="card table-scroll">
<table class="data">${rows}</table>
</div>
<div class="card">
<h3 style="margin-top:0">${esc(t(lang, 'add_service'))}</h3>
<form method="post" action="/admin/services">
  ${csrfField(ctx)}
  <div class="grid2">
    <div><label>${esc(t(lang, 'service_name_ar'))}</label>
    <input type="text" name="name_ar" required></div>
    <div><label>${esc(t(lang, 'service_name_en'))}</label>
    <input type="text" name="name_en"></div>
  </div>
  <label>${esc(t(lang, 'sort_order'))}</label>
  <input type="number" name="sort_order" value="${services.length + 1}">
  <button class="btn" type="submit">${esc(t(lang, 'add'))}</button>
</form>
</div>`;
  return adminLayout(lang, t(lang, 'services'), 'services', body, ctx);
}

async function queuePage(ctx, branch, query, mode = 'admin', opts = {}) {
  const { lang } = ctx;
  const today = todayStr();
  const base = mode === 'staff' ? '/staff' : '/admin';
  const branches = (await getBranches()).filter((b) => canAccessBranch(ctx, b.id));
  const tabs = branches.length > 1 ? branches.map((b) =>
    `<a href="${base}/queue/${b.id}" class="${b.id === branch.id ? 'active' : ''}">${esc(localName(b, lang))}</a>`
  ).join('') : '';
  const servingAll = await servingTickets(branch.id, today);
  const mine = await myServingTicket(ctx, today);
  const colleagues = servingAll.filter((tk) => !mine || tk.id !== mine.id);
  const waiting = await dbAll("SELECT * FROM tickets WHERE branch_id = ? AND day = ? AND status = 'waiting' ORDER BY number", branch.id, today);
  const finished = await dbAll(`SELECT * FROM tickets WHERE branch_id = ? AND day = ?
     AND status IN ('done','noshow','cancelled') ORDER BY number DESC LIMIT 30`, branch.id, today);
  const svcName = (tk) => lang === 'en' ? (tk.service_name_en || tk.service_name_ar) : tk.service_name_ar;
  const mineBranch = mine && mine.branch_id !== branch.id ? await getBranch(mine.branch_id) : null;

  const finishForms = (tk, formBase) => `
       <div class="row-flex" style="justify-content:center;margin-top:14px">
         <form class="inline-form" method="post" action="${formBase}/ticket/${tk.id}/done">
           ${csrfField(ctx)}<button class="btn btn-small" type="submit">${esc(t(lang, 'done_btn'))}</button>
         </form>
         <form class="inline-form" method="post" action="${formBase}/ticket/${tk.id}/noshow">
           ${csrfField(ctx)}<button class="btn btn-small btn-danger" type="submit">${esc(t(lang, 'noshow_btn'))}</button>
         </form>
       </div>`;

  // My own current customer — the only actionable serving ticket on my screen.
  const myCard = `<div class="card ticket ${mine ? 'serving' : ''}">
  <div class="lbl">${esc(t(lang, 'my_current_customer'))} — ${esc(localName(branch, lang))} ${statusBadge(lang, branch.is_open)}</div>
  <div class="big">${mine ? mine.number : '—'}</div>
  ${mine
    ? `<div class="state">${mine.customer_name ? esc(mine.customer_name) + ' · ' : ''}${esc(svcName(mine))}${mine.mobile ? ` · <span dir="ltr">${esc(mine.mobile)}</span>` : ''}</div>
       <div class="hint">${esc(sourceLabel(lang, mine))}</div>
       ${mineBranch ? `<div class="hint">${esc(t(lang, 'branch'))}: <b>${esc(localName(mineBranch, lang))}</b></div>` : ''}
       ${finishForms(mine, base)}`
    : `<div class="state">${esc(t(lang, 'nobody_serving'))}</div>`}
  ${mine
    ? `<p class="hint" style="margin-top:14px;font-weight:700">${esc(t(lang, 'finish_current_first'))}</p>
       <button class="btn btn-yellow" type="button" disabled>${esc(t(lang, 'call_next'))}</button>`
    : `<form method="post" action="${base}/queue/${branch.id}/next">
    ${csrfField(ctx)}
    <button class="btn btn-yellow" type="submit" ${waiting.length ? '' : 'disabled'}>
      ${esc(t(lang, 'call_next'))}${waiting.length ? ` (${waiting[0].number})` : ''}
    </button>
  </form>`}
</div>`;

  // Colleagues' current customers: visible for awareness, never actionable
  // from a staff screen. In admin mode this becomes the per-employee
  // overview (every employee + his current ticket) with force-finish.
  let colleaguesCard = '';
  if (mode === 'admin') {
    const employees = await dbAll(
      'SELECT * FROM employees WHERE active = 1 AND (all_branches = 1 OR branch_id = ?) ORDER BY name, id',
      branch.id);
    const slotRow = (who, tk) => `<div class="serving-row">
      <span class="who">${esc(who)}</span>
      ${tk
        ? `<span class="n">${tk.number}</span>
           <span class="meta">${tk.customer_name ? esc(tk.customer_name) + ' · ' : ''}${esc(svcName(tk))}${tk.mobile ? ` · <span dir="ltr">${esc(tk.mobile)}</span>` : ''} · ${esc(sourceLabel(lang, tk))}</span>
           <span class="actions row-flex">
             <form class="inline-form" method="post" action="/admin/ticket/${tk.id}/done">
               ${csrfField(ctx)}<button class="btn btn-small" type="submit">${esc(t(lang, 'done_btn'))}</button>
             </form>
             <form class="inline-form" method="post" action="/admin/ticket/${tk.id}/noshow">
               ${csrfField(ctx)}<button class="btn btn-small btn-danger" type="submit">${esc(t(lang, 'noshow_btn'))}</button>
             </form>
           </span>`
        : `<span class="meta">${esc(t(lang, 'no_current_customer'))}</span>`}
    </div>`;
    const adminTicket = servingAll.find((tk) => tk.served_by_employee_id == null) || null;
    const rows = [slotRow(t(lang, 'management'), adminTicket)];
    for (const emp of employees) {
      const tk = servingAll.find((x) => Number(x.served_by_employee_id) === Number(emp.id)) || null;
      rows.push(slotRow(emp.name, tk));
    }
    // Serving tickets whose employee is not in the list above (e.g. legacy
    // or reassigned) still show up so admin can force-finish them.
    const listedIds = new Set(employees.map((e) => Number(e.id)));
    for (const tk of servingAll) {
      if (tk.served_by_employee_id != null && !listedIds.has(Number(tk.served_by_employee_id))) {
        rows.push(slotRow(servedByLabel(lang, tk) || t(lang, 'employee'), tk));
      }
    }
    colleaguesCard = `<div class="card">
<h3 style="margin-top:0">${esc(t(lang, 'staff_slots'))} — ${esc(localName(branch, lang))}</h3>
<div class="serving-list">${rows.join('')}</div>
</div>`;
  } else if (colleagues.length) {
    colleaguesCard = `<div class="card">
<h3 style="margin-top:0">${esc(t(lang, 'colleagues_serving'))}</h3>
<div class="serving-list">${colleagues.map((tk) => `<div class="serving-row">
  <span class="n">${tk.number}</span>
  <span class="who">${esc(servedByLabel(lang, tk) || t(lang, 'employee'))}</span>
  <span class="meta">${tk.customer_name ? esc(tk.customer_name) + ' · ' : ''}${esc(svcName(tk))} · ${esc(sourceLabel(lang, tk))}</span>
</div>`).join('')}</div>
</div>`;
  }

  const waitingRows = waiting.map((tk) => `<tr>
    <td><b style="font-size:20px">${tk.number}</b></td>
    <td>${tk.customer_name ? esc(tk.customer_name) : '—'}</td>
    <td>${esc(svcName(tk))}</td>
    <td dir="ltr">${tk.mobile ? esc(tk.mobile) : '—'}</td>
    <td>${esc(sourceLabel(lang, tk))}</td>
    <td>${minutesAgo(tk.created_at)} ${esc(t(lang, 'minute'))}</td>
    <td>
      <form class="inline-form" method="post" action="${base}/ticket/${tk.id}/cancel">
        ${csrfField(ctx)}
        <button class="btn btn-small btn-secondary" type="submit">${esc(t(lang, 'cancel_btn'))}</button>
      </form>
    </td>
  </tr>`).join('');
  const finishedRows = finished.map((tk) => `<tr>
    <td>${tk.number}</td>
    <td>${tk.customer_name ? esc(tk.customer_name) : '—'}</td>
    <td>${esc(svcName(tk))}</td><td dir="ltr">${tk.mobile ? esc(tk.mobile) : '—'}</td>
    <td>${esc(sourceLabel(lang, tk))}</td>
    <td>${esc(t(lang, 'status_' + tk.status))}</td>
    <td>${tk.served_by ? esc(servedByLabel(lang, tk)) : '—'}</td>
  </tr>`).join('');
  // Result of a manual add: big number to tell/write for the customer,
  // how many are ahead, and a one-tap serve-now when this employee is
  // free and the ticket is first in the waiting queue. Kept in the query
  // string (?added= / ?dupwalk=) so the auto-refresh keeps it visible.
  let resultCard = '';
  const resultId = Number(query.added || query.dupwalk || 0);
  if (resultId) {
    const tk = await dbGet(
      'SELECT * FROM tickets WHERE id = ? AND branch_id = ? AND day = ?',
      resultId, branch.id, today);
    if (tk) {
      const ahead = await ticketAhead(tk);
      const canServeNow = !mine && tk.status === 'waiting' &&
        waiting.length > 0 && waiting[0].id === tk.id;
      resultCard = `<div class="card ticket ${tk.status === 'serving' ? 'serving' : ''}">
  <div class="lbl">${esc(t(lang, query.dupwalk ? 'walkin_duplicate' : 'walkin_added'))}</div>
  <div class="big">${tk.number}</div>
  <div class="state">${tk.customer_name ? esc(tk.customer_name) + ' · ' : ''}${esc(svcName(tk))}</div>
  ${tk.status === 'waiting'
    ? `<div class="hint" style="font-size:16px;font-weight:800">${ahead === 0
        ? esc(t(lang, 'nobody_ahead_them'))
        : `${esc(t(lang, 'ahead_of_them'))}: ${ahead}`}</div>`
    : ''}
  ${canServeNow ? `<form method="post" action="${base}/ticket/${tk.id}/serve-now" style="margin-top:14px">
    ${csrfField(ctx)}
    <button class="btn btn-yellow" type="submit">${esc(t(lang, 'serve_now'))} (${tk.number})</button>
  </form>` : ''}
</div>`;
    }
  }

  // Add a walk-in customer manually (customer has no phone / can't book).
  const formVals = opts.form || {};
  const addCustomerCard = `<div class="card">
<h3 style="margin-top:0">${esc(t(lang, 'add_customer'))} — ${esc(localName(branch, lang))}</h3>
<p class="sub">${esc(t(lang, 'add_customer_hint'))}</p>
${alertHtml('error', opts.error)}
<form method="post" action="${base}/queue/${branch.id}/add-customer">
  ${csrfField(ctx)}
  <div class="grid2">
    <div><label for="walkin_name">${esc(t(lang, 'customer_name_optional'))}</label>
    <input id="walkin_name" type="text" name="customer_name" maxlength="80" value="${esc(formVals.customer_name || '')}"></div>
    <div><label for="walkin_mobile">${esc(t(lang, 'mobile_optional'))}</label>
    <input id="walkin_mobile" type="tel" inputmode="tel" name="mobile" placeholder="${esc(t(lang, 'mobile_hint'))}" value="${esc(formVals.mobile || '')}"></div>
  </div>
  <label for="walkin_service">${esc(t(lang, 'service'))}</label>
  <select id="walkin_service" name="service_id" required>${serviceOptions(lang, formVals.service_id, await getServices())}</select>
  <button class="btn" type="submit">${esc(t(lang, 'add_to_queue'))}</button>
</form>
</div>`;

  const body = `${flashFromQuery(lang, query)}
${tabs ? `<nav class="admin-nav">${tabs}</nav>` : ''}
${resultCard}
${myCard}
${addCustomerCard}
${colleaguesCard}
<div class="card">
<h3 style="margin-top:0">${esc(t(lang, 'waiting_list'))} (${waiting.length})</h3>
${waiting.length
  ? `<div class="table-scroll"><table class="data">
     <tr><th>${esc(t(lang, 'number'))}</th><th>${esc(t(lang, 'customer'))}</th>
     <th>${esc(t(lang, 'service'))}</th>
     <th>${esc(t(lang, 'mobile'))}</th><th>${esc(t(lang, 'source'))}</th>
     <th>${esc(t(lang, 'waited'))}</th><th></th></tr>
     ${waitingRows}</table></div>`
  : `<p class="sub">${esc(t(lang, 'no_waiting'))}</p>`}
</div>
${finished.length ? `<div class="card">
<h3 style="margin-top:0">${esc(t(lang, 'today_finished'))}</h3>
<div class="table-scroll"><table class="data">
<tr><th>${esc(t(lang, 'number'))}</th><th>${esc(t(lang, 'customer'))}</th>
<th>${esc(t(lang, 'service'))}</th>
<th>${esc(t(lang, 'mobile'))}</th><th>${esc(t(lang, 'source'))}</th>
<th></th><th>${esc(t(lang, 'served_by_short'))}</th></tr>
${finishedRows}</table></div>
</div>` : ''}
<script>
(function(){
  var branchId = ${branch.id};
  var last = null;
  var timer = null;
  function schedule(ms){
    clearTimeout(timer);
    timer = setTimeout(poll, ms || 8000);
  }
  function poll(){
    if (document.hidden) { schedule(60000); return; }
    fetch('/api/${mode}/queue/' + branchId).then(function(r){ return r.json(); }).then(function(d){
      var sig = JSON.stringify(d.tickets || d);
      if(last !== null && sig !== last) location.reload();
      last = sig;
      schedule(d.pollMs);
    }).catch(function(){ schedule(20000); });
  }
  document.addEventListener('visibilitychange', function(){
    if (!document.hidden) poll();
  });
  poll();
})();
</script>`;
  return mode === 'staff'
    ? staffLayout(lang, t(lang, 'queue_control'), 'queue_control', body, ctx)
    : adminLayout(lang, t(lang, 'queue_control'), 'queue', body, ctx);
}

async function appointmentsAdminPage(ctx, query, mode = 'admin') {
  const { lang } = ctx;
  const today = todayStr();
  const base = mode === 'staff' ? '/staff' : '/admin';
  const branches = (await getBranches()).filter((b) => canAccessBranch(ctx, b.id));
  const lockedBranch = (ctx.user && ctx.user.role === 'employee' && !ctx.user.all_branches)
    ? ctx.user.branch_id : null;
  let branchFilter = lockedBranch != null ? lockedBranch
    : (query.branch ? Number(query.branch) : null);
  if (branchFilter != null && !canAccessBranch(ctx, branchFilter)) branchFilter = -1;
  let sql = `SELECT a.*, b.name_ar AS branch_ar, b.name_en AS branch_en
             FROM appointments a JOIN branches b ON b.id = a.branch_id
             WHERE a.status = 'booked' AND a.date >= ?`;
  const args = [today];
  if (branchFilter) { sql += ' AND a.branch_id = ?'; args.push(branchFilter); }
  sql += ' ORDER BY a.date, a.time, a.number';
  const appts = await dbAll(sql, ...args);
  const svcName = (a) => lang === 'en' ? (a.service_name_en || a.service_name_ar) : a.service_name_ar;
  const rows = appts.map((a) => `<tr>
    <td><b>${a.number}</b></td>
    <td>${esc(lang === 'en' ? (a.branch_en || a.branch_ar) : a.branch_ar)}</td>
    <td>${esc(fmtDate(a.date, lang))}<br>${esc(fmtTime12(a.time, lang))}</td>
    <td>${esc(svcName(a))}</td>
    <td dir="ltr">${esc(a.mobile)}</td>
    <td><div class="row-flex">
      <form class="inline-form" method="post" action="${base}/appointment/${a.id}/pull">
        ${csrfField(ctx)}
        <button class="btn btn-small" type="submit">${esc(t(lang, 'pull_to_queue'))}</button>
      </form>
      <form class="inline-form" method="post" action="${base}/appointment/${a.id}/cancel"
            onsubmit="return confirm(${JSON.stringify(t(lang, 'confirm_cancel'))})">
        ${csrfField(ctx)}
        <button class="btn btn-small btn-danger" type="submit">${esc(t(lang, 'cancel_btn'))}</button>
      </form>
    </div></td>
  </tr>`).join('');
  const filterOptions = `<option value="">${esc(t(lang, 'all_branches'))}</option>` +
    branches.map((b) =>
      `<option value="${b.id}"${branchFilter === b.id ? ' selected' : ''}>${esc(localName(b, lang))}</option>`
    ).join('');
  const body = `${flashFromQuery(lang, query)}
${lockedBranch == null ? `<div class="card">
<form method="get" action="${base}/appointments">
  <div class="row-flex">
    <select name="branch" class="grow" onchange="this.form.submit()">${filterOptions}</select>
  </div>
</form>
</div>` : ''}
<div class="card table-scroll">
${appts.length
  ? `<table class="data">
     <tr><th>${esc(t(lang, 'appt_number'))}</th><th>${esc(t(lang, 'branch'))}</th>
     <th>${esc(t(lang, 'date'))}</th><th>${esc(t(lang, 'service'))}</th>
     <th>${esc(t(lang, 'mobile'))}</th><th></th></tr>
     ${rows}</table>`
  : `<p class="sub">${esc(t(lang, 'no_appointments'))}</p>`}
</div>`;
  return mode === 'staff'
    ? staffLayout(lang, t(lang, 'appointments'), 'appointments', body, ctx)
    : adminLayout(lang, t(lang, 'appointments'), 'appointments', body, ctx);
}

function settingsPage(ctx, query, error) {
  const { lang } = ctx;
  const body = `${flashFromQuery(lang, query)}${alertHtml('error', error)}
<div class="card">
<h3 style="margin-top:0">${esc(t(lang, 'settings'))}</h3>
<form method="post" action="/admin/settings">
  ${csrfField(ctx)}
  <div class="grid2">
    <div><label>${esc(t(lang, 'brand_name_ar'))}</label>
    <input type="text" name="brand_ar" value="${esc(getSetting('brand_ar'))}" required></div>
    <div><label>${esc(t(lang, 'brand_name_en'))}</label>
    <input type="text" name="brand_en" value="${esc(getSetting('brand_en'))}"></div>
    <div><label>${esc(t(lang, 'tagline_ar'))}</label>
    <input type="text" name="tagline_ar" value="${esc(getSetting('tagline_ar'))}"></div>
    <div><label>${esc(t(lang, 'tagline_en'))}</label>
    <input type="text" name="tagline_en" value="${esc(getSetting('tagline_en'))}"></div>
  </div>
  <button class="btn" type="submit">${esc(t(lang, 'save'))}</button>
</form>
</div>
<div class="card">
<h3 style="margin-top:0">${esc(t(lang, 'change_password'))}</h3>
<form method="post" action="/admin/settings/password">
  ${csrfField(ctx)}
  <label>${esc(t(lang, 'current_password'))}</label>
  <input type="password" name="current_password" autocomplete="current-password" required>
  <label>${esc(t(lang, 'new_password'))}</label>
  <input type="password" name="new_password" autocomplete="new-password" required>
  <label>${esc(t(lang, 'password_confirm'))}</label>
  <input type="password" name="new_password2" autocomplete="new-password" required>
  <button class="btn" type="submit">${esc(t(lang, 'save'))}</button>
</form>
</div>
<div class="card">
<h3 style="margin-top:0">${esc(t(lang, 'data_tools'))}</h3>
<p><b>${esc(t(lang, 'reset_today'))}</b><br><span class="hint">${esc(t(lang, 'reset_today_desc'))}</span></p>
<form method="post" action="/admin/data/reset-today"
      onsubmit="return confirm(${JSON.stringify(t(lang, 'confirm_reset'))})">
  ${csrfField(ctx)}
  <button class="btn btn-secondary" type="submit">${esc(t(lang, 'reset_today'))}</button>
</form>
<p style="margin-top:22px"><b>${esc(t(lang, 'clear_all'))}</b><br><span class="hint">${esc(t(lang, 'clear_all_desc'))}</span></p>
<form method="post" action="/admin/data/clear-all"
      onsubmit="return confirm(${JSON.stringify(t(lang, 'confirm_clear'))})">
  ${csrfField(ctx)}
  <button class="btn btn-danger" type="submit">${esc(t(lang, 'clear_all'))}</button>
</form>
</div>`;
  return adminLayout(lang, t(lang, 'settings'), 'settings', body, ctx);
}

// ---------- employees (admin) ----------
async function branchSelectOptions(lang, selected) {
  // selected: 'all' or branch id
  const branches = await getBranches();
  return `<option value="all"${selected === 'all' ? ' selected' : ''}>${esc(t(lang, 'all_branches'))}</option>` +
    branches.map((b) =>
      `<option value="${b.id}"${String(selected) === String(b.id) ? ' selected' : ''}>${esc(localName(b, lang))}</option>`
    ).join('');
}
async function employeeBranchLabel(lang, emp) {
  if (emp.all_branches) return t(lang, 'all_branches');
  if (emp.branch_id == null) return '—';
  const b = await getBranch(emp.branch_id);
  return b ? localName(b, lang) : '—';
}
async function employeesAdminPage(ctx, query, error) {
  const { lang } = ctx;
  const employees = await dbAll('SELECT * FROM employees ORDER BY name, id');
  const branches = await getBranches();
  const rows = (await Promise.all(employees.map(async (e) => `<tr>
    <td><b>${esc(e.name)}</b><br><span class="hint" dir="ltr">${esc(e.username)}</span></td>
    <td>${esc(await employeeBranchLabel(lang, e))}</td>
    <td>${e.active
      ? `<span class="badge badge-open"><span class="dot"></span>${esc(t(lang, 'active'))}</span>`
      : `<span class="badge badge-closed"><span class="dot"></span>${esc(t(lang, 'disabled'))}</span>`}</td>
    <td><div class="row-flex">
      <a class="btn btn-small btn-secondary" href="/admin/employees/${e.id}/edit">${esc(t(lang, 'edit'))}</a>
      <form class="inline-form" method="post" action="/admin/employees/${e.id}/toggle">
        ${csrfField(ctx)}
        <button class="btn btn-small btn-secondary" type="submit">${esc(e.active ? t(lang, 'disable') : t(lang, 'enable'))}</button>
      </form>
      <form class="inline-form" method="post" action="/admin/employees/${e.id}/delete"
            onsubmit="return confirm(${JSON.stringify(t(lang, 'confirm_delete_employee'))})">
        ${csrfField(ctx)}
        <button class="btn btn-small btn-danger" type="submit">${esc(t(lang, 'del'))}</button>
      </form>
    </div></td>
  </tr>`))).join('');
  const body = `${flashFromQuery(lang, query)}${alertHtml('error', error)}
<p class="sub">${esc(t(lang, 'employee_hint'))}</p>
<div class="card table-scroll">
${employees.length
  ? `<table class="data">
     <tr><th>${esc(t(lang, 'employee_name'))}</th><th>${esc(t(lang, 'assigned_branch'))}</th><th></th><th></th></tr>
     ${rows}</table>`
  : `<p class="sub">${esc(t(lang, 'no_employees'))}</p>`}
</div>
<div class="card">
<h3 style="margin-top:0">${esc(t(lang, 'add_employee'))}</h3>
<form method="post" action="/admin/employees">
  ${csrfField(ctx)}
  <div class="grid2">
    <div><label>${esc(t(lang, 'employee_name'))}</label>
    <input type="text" name="name" required></div>
    <div><label>${esc(t(lang, 'username'))}</label>
    <input type="text" name="username" autocomplete="off" required></div>
    <div><label>${esc(t(lang, 'initial_password'))}</label>
    <input type="password" name="password" autocomplete="new-password" required></div>
    <div><label>${esc(t(lang, 'assigned_branch'))}</label>
    <select name="branch">${await branchSelectOptions(lang, branches[0] ? branches[0].id : 'all')}</select></div>
  </div>
  <button class="btn" type="submit">${esc(t(lang, 'add'))}</button>
</form>
</div>`;
  return adminLayout(lang, t(lang, 'employees'), 'employees', body, ctx);
}
async function employeeEditPage(ctx, emp, query, error) {
  const { lang } = ctx;
  const selected = emp.all_branches ? 'all' : emp.branch_id;
  const body = `${flashFromQuery(lang, query)}${alertHtml('error', error)}
<div class="card">
<h3 style="margin-top:0">${esc(t(lang, 'edit_employee'))}: ${esc(emp.name)}
  <span class="hint" dir="ltr">(${esc(emp.username)})</span></h3>
<form method="post" action="/admin/employees/${emp.id}">
  ${csrfField(ctx)}
  <div class="grid2">
    <div><label>${esc(t(lang, 'employee_name'))}</label>
    <input type="text" name="name" value="${esc(emp.name)}" required></div>
    <div><label>${esc(t(lang, 'assigned_branch'))}</label>
    <select name="branch">${await branchSelectOptions(lang, selected)}</select></div>
  </div>
  <label style="font-weight:600">
    <input type="checkbox" name="active" value="1"${emp.active ? ' checked' : ''}>
    ${esc(t(lang, 'active'))}
  </label>
  <button class="btn" type="submit">${esc(t(lang, 'save'))}</button>
</form>
</div>
<div class="card">
<h3 style="margin-top:0">${esc(t(lang, 'reset_password'))}</h3>
<form method="post" action="/admin/employees/${emp.id}/reset-password">
  ${csrfField(ctx)}
  <div class="grid2">
    <div><label>${esc(t(lang, 'new_password'))}</label>
    <input type="password" name="password" autocomplete="new-password" required></div>
    <div><label>${esc(t(lang, 'password_confirm'))}</label>
    <input type="password" name="password2" autocomplete="new-password" required></div>
  </div>
  <button class="btn btn-secondary" type="submit">${esc(t(lang, 'save'))}</button>
</form>
</div>
<p><a href="/admin/employees">← ${esc(t(lang, 'employees'))}</a></p>`;
  return adminLayout(lang, t(lang, 'edit_employee'), 'employees', body, ctx);
}
async function parseBranchChoice(value) {
  if (value === 'all') return { branch_id: null, all_branches: 1 };
  const branch = await getBranch(Number(value));
  if (!branch) return null;
  return { branch_id: branch.id, all_branches: 0 };
}

// ---------- staff pages ----------
function staffPasswordPage(ctx, query, error) {
  const { lang } = ctx;
  const body = `${flashFromQuery(lang, query)}${alertHtml('error', error)}
<div class="card">
<h3 style="margin-top:0">${esc(t(lang, 'change_my_password'))}</h3>
<form method="post" action="/staff/password">
  ${csrfField(ctx)}
  <label>${esc(t(lang, 'current_password'))}</label>
  <input type="password" name="current_password" autocomplete="current-password" required>
  <label>${esc(t(lang, 'new_password'))}</label>
  <input type="password" name="new_password" autocomplete="new-password" required>
  <label>${esc(t(lang, 'password_confirm'))}</label>
  <input type="password" name="new_password2" autocomplete="new-password" required>
  <button class="btn" type="submit">${esc(t(lang, 'save'))}</button>
</form>
</div>`;
  return staffLayout(lang, t(lang, 'change_my_password'), 'change_my_password', body, ctx);
}
function staffNoBranchPage(ctx) {
  const { lang } = ctx;
  const body = `<div class="card" style="text-align:center">
<p style="font-size:18px;font-weight:800">${esc(t(lang, 'no_branch_assigned'))}</p>
</div>`;
  return staffLayout(lang, t(lang, 'staff_panel'), 'queue_control', body, ctx);
}

// ---------- routing ----------
const routes = [];
function route(method, pattern, handler) {
  const paramNames = [];
  const regex = new RegExp('^' + pattern.replace(/:[a-zA-Z]+/g, (m) => {
    paramNames.push(m.slice(1));
    return '([^/]+)';
  }) + '$');
  routes.push({ method, regex, paramNames, handler });
}

// customer
route('GET', '/', async (req, res, p, q, b, ctx) => sendHtml(res, 200, await homePage(ctx)));
route('GET', '/branch/:id', async (req, res, p, q, b, ctx) => {
  const branch = await getBranch(Number(p.id));
  if (!branch) return sendHtml(res, 404, layout(ctx.lang, '404', `<div class="card">${esc(t(ctx.lang, 'err_not_found'))}</div>`));
  return sendHtml(res, 200, await branchPage(ctx, branch));
});
route('POST', '/branch/:id/book', bookTicketHandler);
route('GET', '/branch/:id/appointments', async (req, res, p, q, b, ctx) => {
  const branch = await getBranch(Number(p.id));
  if (!branch) return sendHtml(res, 404, layout(ctx.lang, '404', `<div class="card">${esc(t(ctx.lang, 'err_not_found'))}</div>`));
  return sendHtml(res, 200, await appointmentsPage(ctx, branch));
});
route('POST', '/branch/:id/appointments', bookAppointmentHandler);
route('GET', '/ticket/:token', async (req, res, p, q, b, ctx) => {
  const ticket = await dbGet('SELECT * FROM tickets WHERE token = ?', p.token);
  if (!ticket) return sendHtml(res, 404, layout(ctx.lang, '404', `<div class="card">${esc(t(ctx.lang, 'err_not_found'))}</div>`));
  return sendHtml(res, 200, await ticketPage(ctx, ticket, q));
});
route('POST', '/ticket/:token/cancel', async (req, res, p, q, b, ctx) => {
  const ticket = await dbGet('SELECT * FROM tickets WHERE token = ?', p.token);
  if (!ticket) return sendHtml(res, 404, layout(ctx.lang, '404', `<div class="card">${esc(t(ctx.lang, 'err_not_found'))}</div>`));
  if (ticket.status === 'waiting') {
    await dbRun("UPDATE tickets SET status = 'cancelled', finished_at = ? WHERE id = ?", new Date().toISOString(), ticket.id);
  }
  return redirect(res, `/ticket/${ticket.token}`);
});
route('GET', '/appointment/:token', async (req, res, p, q, b, ctx) => {
  const appt = await dbGet('SELECT * FROM appointments WHERE token = ?', p.token);
  if (!appt) return sendHtml(res, 404, layout(ctx.lang, '404', `<div class="card">${esc(t(ctx.lang, 'err_not_found'))}</div>`));
  return sendHtml(res, 200, await appointmentPage(ctx, appt));
});
route('POST', '/appointment/:token/cancel', async (req, res, p, q, b, ctx) => {
  const appt = await dbGet('SELECT * FROM appointments WHERE token = ?', p.token);
  if (!appt) return sendHtml(res, 404, layout(ctx.lang, '404', `<div class="card">${esc(t(ctx.lang, 'err_not_found'))}</div>`));
  if (appt.status === 'booked') {
    await dbRun("UPDATE appointments SET status = 'cancelled' WHERE id = ?", appt.id);
  }
  return redirect(res, `/appointment/${appt.token}`);
});
route('GET', '/display', async (req, res, p, q, b, ctx) => {
  const { lang } = ctx;
  const cards = (await getBranches()).map((br) =>
    `<a class="card branch-card" href="/display/${br.id}">
       <span class="name">${esc(localName(br, lang))}</span>
       <span class="chev">${CHEV_SVG}</span>
     </a>`).join('');
  return sendHtml(res, 200, layout(lang, t(lang, 'display_screen'),
    `<h1>${esc(t(lang, 'display_screen'))}</h1>${cards}`));
});
route('GET', '/display/:id', async (req, res, p, q, b, ctx) => {
  const branch = await getBranch(Number(p.id));
  if (!branch) return sendHtml(res, 404, layout(ctx.lang, '404', `<div class="card">${esc(t(ctx.lang, 'err_not_found'))}</div>`));
  return sendHtml(res, 200, displayPage(ctx, branch));
});

// JSON APIs
route('GET', '/api/ticket/:token', async (req, res, p, q, b, ctx) => {
  const ticket = await dbGet('SELECT * FROM tickets WHERE token = ?', p.token);
  if (!ticket) return sendJson(res, 404, { error: 'not_found' });
  const serving = await servingTickets(ticket.branch_id, ticket.day);
  const lang = ctx.lang;
  return sendJson(res, 200, {
    number: ticket.number,
    status: ticket.status,
    ahead: await ticketAhead(ticket),
    nowServing: serving.length ? serving[0].number : null,
    nowServingNumbers: serving.map((x) => x.number),
    servedBy: ticket.status === 'serving' ? (servedByLabel(lang, ticket) || null) : null,
  });
});
route('GET', '/api/branch/:id/slots', async (req, res, p, q) => {
  const branch = await getBranch(Number(p.id));
  if (!branch) return sendJson(res, 404, { error: 'not_found' });
  const date = String(q.date || '');
  if (!/^\d{4}-\d{2}-\d{2}$/.test(date)) return sendJson(res, 400, { error: 'bad_date' });
  return sendJson(res, 200, { slots: await slotsFor(branch.id, date) });
});
route('GET', '/api/display/:id', async (req, res, p, q, b, ctx) => {
  const branch = await getBranch(Number(p.id));
  if (!branch) return sendJson(res, 404, { error: 'not_found' });
  const today = todayStr();
  const serving = await servingTickets(branch.id, today);
  const next = (await dbAll("SELECT number FROM tickets WHERE branch_id = ? AND day = ? AND status = 'waiting' ORDER BY number LIMIT 5", branch.id, today)).map((r) => r.number);
  // One counter card per employee assigned to this branch (idle counters
  // stay visible as «متاح»), plus management/legacy serving tickets.
  const svcOf = (tk) => ctx.lang === 'en'
    ? (tk.service_name_en || tk.service_name_ar) : tk.service_name_ar;
  const employees = await dbAll(
    'SELECT * FROM employees WHERE active = 1 AND (all_branches = 1 OR branch_id = ?) ORDER BY name, id',
    branch.id);
  const counters = [];
  for (const emp of employees) {
    const here = serving.find((tk) => Number(tk.served_by_employee_id) === Number(emp.id));
    let state = 'available';
    if (here) state = 'serving';
    else {
      const elsewhere = await dbGet(
        "SELECT id FROM tickets WHERE day = ? AND status = 'serving' AND served_by_employee_id = ? LIMIT 1",
        today, emp.id);
      if (elsewhere) state = 'busy';
    }
    counters.push({
      employeeId: emp.id,
      name: emp.name,
      number: here ? here.number : null,
      service: here ? svcOf(here) : null,
      state,
    });
  }
  const listed = new Set(employees.map((e) => Number(e.id)));
  for (const tk of serving) {
    if (tk.served_by_employee_id == null || !listed.has(Number(tk.served_by_employee_id))) {
      counters.push({
        employeeId: tk.served_by_employee_id,
        name: servedByLabel(ctx.lang, tk) || t(ctx.lang, 'management'),
        number: tk.number,
        service: svcOf(tk),
        state: 'serving',
      });
    }
  }
  return sendJson(res, 200, {
    pollMs: await pollMsFor(branch, serving.length + next.length, 4000),
    current: serving.length ? serving[0].number : null,
    serving: serving.map((tk) => ({
      number: tk.number,
      servedBy: servedByLabel(ctx.lang, tk) || null,
      service: svcOf(tk),
    })),
    counters,
    next,
  });
});
async function queueApiHandler(req, res, p, q, b, ctx) {
  if (!ctx.user) return sendJson(res, 401, { error: 'unauthorized' });
  if (!canAccessBranch(ctx, Number(p.id))) return sendJson(res, 403, { error: 'forbidden' });
  const today = todayStr();
  const rows = await dbAll(`SELECT id, number, status, served_by, served_by_employee_id,
     customer_name, source, added_by FROM tickets
     WHERE branch_id = ? AND day = ? AND status IN ('waiting','serving') ORDER BY number`, Number(p.id), today);
  const branch = await getBranch(Number(p.id));
  return sendJson(res, 200, {
    tickets: rows,
    pollMs: branch ? await pollMsFor(branch, rows.length, 8000) : 8000,
  });
}
route('GET', '/api/admin/queue/:id', async (req, res, p, q, b, ctx) => {
  if (!ctx.admin) return sendJson(res, 401, { error: 'unauthorized' });
  return queueApiHandler(req, res, p, q, b, ctx);
});
route('GET', '/api/staff/queue/:id', queueApiHandler);

// admin auth
route('GET', '/admin/setup', async (req, res, p, q, b, ctx) => {
  if (await adminExists()) return redirect(res, ctx.admin ? '/admin' : '/admin/login');
  return sendHtml(res, 200, setupPage(ctx));
});
route('POST', '/admin/setup', setupHandler);
route('GET', '/admin/login', async (req, res, p, q, b, ctx) => {
  if (!await adminExists()) return redirect(res, '/admin/setup');
  if (ctx.admin) return redirect(res, '/admin');
  if (ctx.employee) return redirect(res, '/staff');
  return sendHtml(res, 200, loginPage(ctx));
});
route('POST', '/admin/login', loginHandler);
route('POST', '/admin/logout', async (req, res, p, q, b, ctx) => {
  if (ctx.user && !guardCsrf(req, res, ctx, b)) return;
  return redirect(res, '/', [cookieHeader('session', '', { maxAge: 0, secure: isHttps(req) })]);
});

// admin pages + actions
route('GET', '/admin', async (req, res, p, q, b, ctx) => {
  if (!await requireAdmin(req, res, ctx)) return;
  return sendHtml(res, 200, await dashboardPage(ctx, q));
});
route('GET', '/admin/branches', async (req, res, p, q, b, ctx) => {
  if (!await requireAdmin(req, res, ctx)) return;
  return sendHtml(res, 200, await branchesAdminPage(ctx, q));
});
route('POST', '/admin/branches', async (req, res, p, q, b, ctx) => {
  if (!await requireAdmin(req, res, ctx) || !guardCsrf(req, res, ctx, b)) return;
  const nameAr = String(b.name_ar || '').trim();
  if (!nameAr) return redirect(res, '/admin/branches');
  const branchId = await dbInsert(
    'INSERT INTO branches (name_ar, name_en, is_open, sort_order, created_at) VALUES (?, ?, 1, ?, ?)',
    nameAr, String(b.name_en || '').trim(), Number(b.sort_order) || 0, new Date().toISOString());
  for (let d = 0; d < 7; d++) {
    await dbRun(
      'INSERT INTO branch_hours (branch_id, weekday, open_time, close_time, is_closed) VALUES (?, ?, ?, ?, 0)',
      branchId, d, '09:00', '23:59');
  }
  return redirect(res, `/admin/branches/${branchId}/edit?ok=saved`);
});
route('GET', '/admin/branches/:id/edit', async (req, res, p, q, b, ctx) => {
  if (!await requireAdmin(req, res, ctx)) return;
  const branch = await getBranch(Number(p.id));
  if (!branch) return redirect(res, '/admin/branches');
  return sendHtml(res, 200, await branchEditPage(ctx, branch, q));
});

// QR booking poster + downloads (admin). The code encodes the absolute
// customer booking URL built from the current host, so a printed poster
// works as long as the domain stays the same.
function sendQrDownload(res, format, url, filename) {
  if (format === 'png') {
    res.writeHead(200, {
      'Content-Type': 'image/png',
      'Content-Disposition': `attachment; filename="${filename}.png"`,
      'X-Content-Type-Options': 'nosniff',
    });
    return res.end(qrPng(url));
  }
  res.writeHead(200, {
    'Content-Type': 'image/svg+xml; charset=utf-8',
    'Content-Disposition': `attachment; filename="${filename}.svg"`,
    'X-Content-Type-Options': 'nosniff',
  });
  return res.end(qrSvg(url));
}
route('GET', '/admin/branches/:id/qr', async (req, res, p, q, b, ctx) => {
  if (!await requireAdmin(req, res, ctx)) return;
  const branch = await getBranch(Number(p.id));
  if (!branch) return redirect(res, '/admin/branches');
  return sendHtml(res, 200, qrPage(ctx, {
    heading: `${t(ctx.lang, 'branch')}: ${localName(branch, ctx.lang)}`,
    url: absoluteUrl(req, `/branch/${branch.id}`),
    downloadBase: `/admin/branches/${branch.id}/qr`,
    hint: t(ctx.lang, 'qr_hint_branch'),
    backHref: '/admin/branches',
    backLabel: t(ctx.lang, 'branches'),
    activeNav: 'branches',
  }));
});
route('GET', '/admin/branches/:id/qr.png', async (req, res, p, q, b, ctx) => {
  if (!await requireAdmin(req, res, ctx)) return;
  const branch = await getBranch(Number(p.id));
  if (!branch) return redirect(res, '/admin/branches');
  return sendQrDownload(res, 'png', absoluteUrl(req, `/branch/${branch.id}`), `qr-branch-${branch.id}`);
});
route('GET', '/admin/branches/:id/qr.svg', async (req, res, p, q, b, ctx) => {
  if (!await requireAdmin(req, res, ctx)) return;
  const branch = await getBranch(Number(p.id));
  if (!branch) return redirect(res, '/admin/branches');
  return sendQrDownload(res, 'svg', absoluteUrl(req, `/branch/${branch.id}`), `qr-branch-${branch.id}`);
});
route('GET', '/admin/qr', async (req, res, p, q, b, ctx) => {
  if (!await requireAdmin(req, res, ctx)) return;
  return sendHtml(res, 200, qrPage(ctx, {
    heading: t(ctx.lang, 'qr_all_branches'),
    url: absoluteUrl(req, '/'),
    downloadBase: '/admin/qr',
    hint: t(ctx.lang, 'qr_hint_all'),
    backHref: '/admin',
    backLabel: t(ctx.lang, 'overview'),
    activeNav: 'overview',
  }));
});
route('GET', '/admin/qr.png', async (req, res, p, q, b, ctx) => {
  if (!await requireAdmin(req, res, ctx)) return;
  return sendQrDownload(res, 'png', absoluteUrl(req, '/'), 'qr-all-branches');
});
route('GET', '/admin/qr.svg', async (req, res, p, q, b, ctx) => {
  if (!await requireAdmin(req, res, ctx)) return;
  return sendQrDownload(res, 'svg', absoluteUrl(req, '/'), 'qr-all-branches');
});
route('POST', '/admin/branches/:id', async (req, res, p, q, b, ctx) => {
  if (!await requireAdmin(req, res, ctx) || !guardCsrf(req, res, ctx, b)) return;
  const branch = await getBranch(Number(p.id));
  if (!branch) return redirect(res, '/admin/branches');
  const nameAr = String(b.name_ar || '').trim() || branch.name_ar;
  await dbRun('UPDATE branches SET name_ar = ?, name_en = ?, is_open = ?, sort_order = ? WHERE id = ?', nameAr, String(b.name_en || '').trim(), b.is_open === '1' ? 1 : 0,
         Number(b.sort_order) || 0, branch.id);
  for (let d = 0; d < 7; d++) {
    const open = /^\d{2}:\d{2}$/.test(b['open_' + d] || '') ? b['open_' + d] : '09:00';
    const close = /^\d{2}:\d{2}$/.test(b['close_' + d] || '') ? b['close_' + d] : '23:59';
    await dbRun(
      `INSERT INTO branch_hours (branch_id, weekday, open_time, close_time, is_closed)
       VALUES (?, ?, ?, ?, ?)
       ON CONFLICT(branch_id, weekday) DO UPDATE SET
         open_time = excluded.open_time, close_time = excluded.close_time, is_closed = excluded.is_closed`,
      branch.id, d, open, close, b['closed_' + d] ? 1 : 0);
  }
  return redirect(res, `/admin/branches/${branch.id}/edit?ok=saved`);
});
route('POST', '/admin/branches/:id/toggle', async (req, res, p, q, b, ctx) => {
  if (!await requireAdmin(req, res, ctx) || !guardCsrf(req, res, ctx, b)) return;
  const branch = await getBranch(Number(p.id));
  if (branch) {
    await dbRun('UPDATE branches SET is_open = ? WHERE id = ?', branch.is_open ? 0 : 1, branch.id);
  }
  const back = req.headers.referer && req.headers.referer.includes('/admin/branches')
    ? '/admin/branches' : '/admin';
  return redirect(res, back + '?ok=done');
});
route('POST', '/admin/branches/:id/delete', async (req, res, p, q, b, ctx) => {
  if (!await requireAdmin(req, res, ctx) || !guardCsrf(req, res, ctx, b)) return;
  await dbRun('DELETE FROM branches WHERE id = ?', Number(p.id));
  return redirect(res, '/admin/branches?ok=done');
});

route('GET', '/admin/services', async (req, res, p, q, b, ctx) => {
  if (!await requireAdmin(req, res, ctx)) return;
  return sendHtml(res, 200, await servicesAdminPage(ctx, q));
});
route('POST', '/admin/services', async (req, res, p, q, b, ctx) => {
  if (!await requireAdmin(req, res, ctx) || !guardCsrf(req, res, ctx, b)) return;
  const nameAr = String(b.name_ar || '').trim();
  if (nameAr) {
    await dbRun('INSERT INTO services (name_ar, name_en, sort_order) VALUES (?, ?, ?)', nameAr, String(b.name_en || '').trim(), Number(b.sort_order) || 0);
  }
  return redirect(res, '/admin/services?ok=saved');
});
route('POST', '/admin/services/:id', async (req, res, p, q, b, ctx) => {
  if (!await requireAdmin(req, res, ctx) || !guardCsrf(req, res, ctx, b)) return;
  const nameAr = String(b.name_ar || '').trim();
  if (nameAr) {
    await dbRun('UPDATE services SET name_ar = ?, name_en = ?, sort_order = ? WHERE id = ?', nameAr, String(b.name_en || '').trim(), Number(b.sort_order) || 0, Number(p.id));
  }
  return redirect(res, '/admin/services?ok=saved');
});
route('POST', '/admin/services/:id/delete', async (req, res, p, q, b, ctx) => {
  if (!await requireAdmin(req, res, ctx) || !guardCsrf(req, res, ctx, b)) return;
  await dbRun('DELETE FROM services WHERE id = ?', Number(p.id));
  return redirect(res, '/admin/services?ok=done');
});

// queue + appointment actions, shared by admin ('admin') and employees ('staff')
async function guardMode(req, res, ctx, body, mode) {
  const ok = await (mode === 'admin' ? await requireAdmin(req, res, ctx) : await requireStaff(req, res, ctx));
  if (!ok) return false;
  if (body !== undefined && !guardCsrf(req, res, ctx, body)) return false;
  return true;
}
function queuePageHandler(mode) {
  return async (req, res, p, q, b, ctx) => {
    if (!await guardMode(req, res, ctx, undefined, mode)) return;
    const branch = await getBranch(Number(p.id));
    if (!branch) return redirect(res, mode === 'staff' ? '/staff' : '/admin');
    if (!requireBranchScope(req, res, ctx, branch.id)) return;
    return sendHtml(res, 200, await queuePage(ctx, branch, q, mode));
  };
}
function callNextHandler(mode) {
  return async (req, res, p, q, b, ctx) => {
    if (!await guardMode(req, res, ctx, b, mode)) return;
    const branch = await getBranch(Number(p.id));
    if (!branch) return redirect(res, mode === 'staff' ? '/staff' : '/admin');
    if (!requireBranchScope(req, res, ctx, branch.id)) return;
    const today = todayStr();
    const now = new Date().toISOString();
    const me = callerIdentity(ctx);
    // Locked: two employees calling at the same moment get two
    // different tickets, never the same one.
    const outcome = await withLock(() => dbTx(async (tx) => {
      const mine = me.employeeId != null
        ? await tx.get(
          "SELECT id FROM tickets WHERE day = ? AND status = 'serving' AND served_by_employee_id = ? LIMIT 1",
          today, me.employeeId)
        : await tx.get(
          "SELECT id FROM tickets WHERE day = ? AND status = 'serving' AND served_by_employee_id IS NULL LIMIT 1",
          today);
      if (mine) return 'busy';
      const next = await tx.get(
        "SELECT * FROM tickets WHERE branch_id = ? AND day = ? AND status = 'waiting' ORDER BY number LIMIT 1",
        branch.id, today);
      if (!next) return 'empty';
      await tx.run(
        `UPDATE tickets SET status = 'serving', called_at = ?, served_by = ?,
           served_by_employee_id = ? WHERE id = ? AND status = 'waiting'`,
        now, me.name, me.employeeId, next.id);
      return 'called';
    }));
    if (outcome === 'busy') return redirect(res, `/${mode}/queue/${branch.id}?err=busy`);
    return redirect(res, `/${mode}/queue/${branch.id}`);
  };
}
function ticketAction(mode, status) {
  return async (req, res, p, q, b, ctx) => {
    if (!await guardMode(req, res, ctx, b, mode)) return;
    const ticket = await dbGet('SELECT * FROM tickets WHERE id = ?', Number(p.id));
    if (!ticket) return redirect(res, mode === 'staff' ? '/staff' : '/admin');
    const isAdmin = mode === 'admin';
    if (status === 'cancelled') {
      // Cancelling a waiting ticket is shared-queue work; a serving
      // ticket can only be finished by its owner (or admin).
      if (ticket.status === 'serving' && !isAdmin && !isMyTicket(ctx, ticket)) {
        return sendHtml(res, 403, forbiddenPage(ctx));
      }
      if (!isAdmin && !canAccessBranch(ctx, ticket.branch_id) && !isMyTicket(ctx, ticket)) {
        return sendHtml(res, 403, forbiddenPage(ctx));
      }
    } else {
      // done / noshow: only the employee serving this ticket, or admin
      // force-finishing any employee's ticket.
      if (!isAdmin && !isMyTicket(ctx, ticket)) {
        return sendHtml(res, 403, forbiddenPage(ctx));
      }
    }
    await withLock(async () => {
      if (status === 'cancelled') {
        await dbRun(`UPDATE tickets SET status = 'cancelled', finished_at = ?
           WHERE id = ? AND status = 'waiting'`, new Date().toISOString(), ticket.id);
      } else {
        const me = callerIdentity(ctx);
        await dbRun(`UPDATE tickets SET status = ?, finished_at = ?,
             served_by = COALESCE(served_by, ?),
             served_by_employee_id = COALESCE(served_by_employee_id, ?)
           WHERE id = ? AND status = 'serving'`,
          status, new Date().toISOString(), me.name, me.employeeId, ticket.id);
      }
    });
    return redirect(res, `/${mode}/queue/${ticket.branch_id}`);
  };
}
function appointmentsPageHandler(mode) {
  return async (req, res, p, q, b, ctx) => {
    if (!await guardMode(req, res, ctx, undefined, mode)) return;
    return sendHtml(res, 200, await appointmentsAdminPage(ctx, q, mode));
  };
}
function appointmentCancelHandler(mode) {
  return async (req, res, p, q, b, ctx) => {
    if (!await guardMode(req, res, ctx, b, mode)) return;
    const appt = await dbGet('SELECT * FROM appointments WHERE id = ?', Number(p.id));
    if (appt) {
      if (!requireBranchScope(req, res, ctx, appt.branch_id)) return;
      await dbRun("UPDATE appointments SET status = 'cancelled' WHERE id = ? AND status = 'booked'", appt.id);
    }
    return redirect(res, `/${mode}/appointments?ok=done`);
  };
}
function appointmentPullHandler(mode) {
  return async (req, res, p, q, b, ctx) => {
    if (!await guardMode(req, res, ctx, b, mode)) return;
    const appt = await dbGet('SELECT * FROM appointments WHERE id = ?', Number(p.id));
    if (!appt || appt.status !== 'booked') return redirect(res, `/${mode}/appointments`);
    if (!requireBranchScope(req, res, ctx, appt.branch_id)) return;
    const branch = await getBranch(appt.branch_id);
    const service = appt.service_id ? await getService(appt.service_id) : null;
    const svc = service || {
      id: null, name_ar: appt.service_name_ar, name_en: appt.service_name_en,
    };
    const me = callerIdentity(ctx);
    const { ticket } = await createTicket(branch, svc, appt.mobile, {
      source: 'appointment', addedBy: me.name, addedByEmployeeId: me.employeeId,
    });
    await dbRun("UPDATE appointments SET status = 'arrived', ticket_id = ? WHERE id = ?", ticket.id, appt.id);
    return redirect(res, `/${mode}/queue/${branch.id}?ok=done`);
  };
}
function addCustomerHandler(mode) {
  return async (req, res, p, q, b, ctx) => {
    if (!await guardMode(req, res, ctx, b, mode)) return;
    const { lang } = ctx;
    const branch = await getBranch(Number(p.id));
    if (!branch) return redirect(res, mode === 'staff' ? '/staff' : '/admin');
    // Employees can only add walk-ins to their own branch (server-side).
    if (!requireBranchScope(req, res, ctx, branch.id)) return;
    const customerName = String(b.customer_name || '').trim().slice(0, 80);
    const mobileRaw = String(b.mobile || '').trim();
    const service = await getService(Number(b.service_id));
    const fail = async (error) => sendHtml(res, 400, await queuePage(ctx, branch, {}, mode, {
      error,
      form: { customer_name: customerName, mobile: mobileRaw, service_id: b.service_id },
    }));
    if (!service) return fail(t(lang, 'err_choose_service'));
    let mobile = '';
    if (mobileRaw) {
      mobile = normalizeMobile(mobileRaw);
      if (!mobile) return fail(t(lang, 'err_invalid_mobile'));
    }
    const me = callerIdentity(ctx);
    const { ticket, duplicate } = await createTicket(branch, service, mobile, {
      customerName: customerName || null,
      source: 'manual',
      addedBy: me.name,
      addedByEmployeeId: me.employeeId,
    });
    if (duplicate) {
      return redirect(res, `/${mode}/queue/${branch.id}?dupwalk=${ticket.id}`);
    }
    return redirect(res, `/${mode}/queue/${branch.id}?added=${ticket.id}`);
  };
}
function serveNowHandler(mode) {
  return async (req, res, p, q, b, ctx) => {
    if (!await guardMode(req, res, ctx, b, mode)) return;
    const ticket = await dbGet('SELECT * FROM tickets WHERE id = ?', Number(p.id));
    if (!ticket) return redirect(res, mode === 'staff' ? '/staff' : '/admin');
    if (!requireBranchScope(req, res, ctx, ticket.branch_id)) return;
    const today = todayStr();
    const now = new Date().toISOString();
    const me = callerIdentity(ctx);
    // Locked + transactional, same as call-next: only when this employee
    // is free and the ticket is first in the waiting queue.
    const outcome = await withLock(() => dbTx(async (tx) => {
      const mine = me.employeeId != null
        ? await tx.get(
          "SELECT id FROM tickets WHERE day = ? AND status = 'serving' AND served_by_employee_id = ? LIMIT 1",
          today, me.employeeId)
        : await tx.get(
          "SELECT id FROM tickets WHERE day = ? AND status = 'serving' AND served_by_employee_id IS NULL LIMIT 1",
          today);
      if (mine) return 'busy';
      const first = await tx.get(
        "SELECT id FROM tickets WHERE branch_id = ? AND day = ? AND status = 'waiting' ORDER BY number LIMIT 1",
        ticket.branch_id, today);
      if (!first || Number(first.id) !== Number(ticket.id)) return 'notfirst';
      const upd = await tx.run(
        `UPDATE tickets SET status = 'serving', called_at = ?, served_by = ?,
           served_by_employee_id = ? WHERE id = ? AND status = 'waiting'`,
        now, me.name, me.employeeId, ticket.id);
      return upd.changes ? 'called' : 'notfirst';
    }));
    if (outcome === 'busy') return redirect(res, `/${mode}/queue/${ticket.branch_id}?err=busy`);
    if (outcome === 'notfirst') return redirect(res, `/${mode}/queue/${ticket.branch_id}?err=notfirst`);
    return redirect(res, `/${mode}/queue/${ticket.branch_id}`);
  };
}
for (const mode of ['admin', 'staff']) {
  route('GET', `/${mode}/queue/:id`, queuePageHandler(mode));
  route('POST', `/${mode}/queue/:id/next`, callNextHandler(mode));
  route('POST', `/${mode}/queue/:id/add-customer`, addCustomerHandler(mode));
  route('POST', `/${mode}/ticket/:id/serve-now`, serveNowHandler(mode));
  route('POST', `/${mode}/ticket/:id/done`, ticketAction(mode, 'done'));
  route('POST', `/${mode}/ticket/:id/noshow`, ticketAction(mode, 'noshow'));
  route('POST', `/${mode}/ticket/:id/cancel`, ticketAction(mode, 'cancelled'));
  route('GET', `/${mode}/appointments`, appointmentsPageHandler(mode));
  route('POST', `/${mode}/appointment/:id/cancel`, appointmentCancelHandler(mode));
  route('POST', `/${mode}/appointment/:id/pull`, appointmentPullHandler(mode));
}

// staff landing + own password
route('GET', '/staff', async (req, res, p, q, b, ctx) => {
  if (!await requireStaff(req, res, ctx)) return;
  const accessible = (await getBranches()).filter((br) => canAccessBranch(ctx, br.id));
  if (!accessible.length) return sendHtml(res, 200, staffNoBranchPage(ctx));
  const target = (ctx.employee && !ctx.employee.all_branches && ctx.employee.branch_id != null)
    ? ctx.employee.branch_id : accessible[0].id;
  return redirect(res, `/staff/queue/${target}`);
});
route('GET', '/staff/password', async (req, res, p, q, b, ctx) => {
  if (!await requireStaff(req, res, ctx)) return;
  return sendHtml(res, 200, staffPasswordPage(ctx, q));
});
route('POST', '/staff/password', async (req, res, p, q, b, ctx) => {
  if (!await requireStaff(req, res, ctx) || !guardCsrf(req, res, ctx, b)) return;
  const { lang } = ctx;
  const table = ctx.user.role === 'admin' ? 'admins' : 'employees';
  const row = await dbGet(`SELECT * FROM ${table} WHERE id = ?`, ctx.user.id);
  const current = String(b.current_password || '');
  const next = String(b.new_password || '');
  const next2 = String(b.new_password2 || '');
  if (!row || !verifyPassword(current, row.salt, row.password_hash)) {
    return sendHtml(res, 400, staffPasswordPage(ctx, {}, t(lang, 'err_current_password')));
  }
  if (next.length < 8) {
    return sendHtml(res, 400, staffPasswordPage(ctx, {}, t(lang, 'err_password_short')));
  }
  if (next !== next2) {
    return sendHtml(res, 400, staffPasswordPage(ctx, {}, t(lang, 'err_password_mismatch')));
  }
  const { salt, hash } = hashPassword(next);
  if (ctx.user.role === 'employee') {
    // bump session_version to invalidate other sessions, re-issue own cookie
    await dbRun('UPDATE employees SET password_hash = ?, salt = ?, session_version = session_version + 1 WHERE id = ?', hash, salt, row.id);
    const emp = await dbGet('SELECT session_version FROM employees WHERE id = ?', row.id);
    const principal = { role: 'employee', id: row.id, session_version: emp.session_version };
    return redirect(res, '/staff/password?ok=saved', [setSessionCookie(req, principal)]);
  }
  await dbRun('UPDATE admins SET password_hash = ?, salt = ? WHERE id = ?', hash, salt, row.id);
  return redirect(res, '/staff/password?ok=saved');
});

// employees management (admin only)
route('GET', '/admin/employees', async (req, res, p, q, b, ctx) => {
  if (!await requireAdmin(req, res, ctx)) return;
  return sendHtml(res, 200, await employeesAdminPage(ctx, q));
});
route('POST', '/admin/employees', async (req, res, p, q, b, ctx) => {
  if (!await requireAdmin(req, res, ctx) || !guardCsrf(req, res, ctx, b)) return;
  const { lang } = ctx;
  const name = String(b.name || '').trim();
  const username = String(b.username || '').trim();
  const password = String(b.password || '');
  const choice = await parseBranchChoice(String(b.branch || 'all'));
  const fail = async (err) => sendHtml(res, 400, await employeesAdminPage(ctx, {}, err));
  if (!name) return fail(t(lang, 'err_name_required'));
  if (username.length < 3) return fail(t(lang, 'err_username_short'));
  if (await usernameTaken(username)) return fail(t(lang, 'err_username_taken'));
  if (password.length < 8) return fail(t(lang, 'err_password_short'));
  if (!choice) return fail(t(lang, 'err_not_found'));
  const { salt, hash } = hashPassword(password);
  await dbRun(`INSERT INTO employees (name, username, password_hash, salt, branch_id, all_branches, active, created_at)
     VALUES (?, ?, ?, ?, ?, ?, 1, ?)`, name, username, hash, salt, choice.branch_id, choice.all_branches, new Date().toISOString());
  return redirect(res, '/admin/employees?ok=saved');
});
route('GET', '/admin/employees/:id/edit', async (req, res, p, q, b, ctx) => {
  if (!await requireAdmin(req, res, ctx)) return;
  const emp = await dbGet('SELECT * FROM employees WHERE id = ?', Number(p.id));
  if (!emp) return redirect(res, '/admin/employees');
  return sendHtml(res, 200, await employeeEditPage(ctx, emp, q));
});
route('POST', '/admin/employees/:id', async (req, res, p, q, b, ctx) => {
  if (!await requireAdmin(req, res, ctx) || !guardCsrf(req, res, ctx, b)) return;
  const { lang } = ctx;
  const emp = await dbGet('SELECT * FROM employees WHERE id = ?', Number(p.id));
  if (!emp) return redirect(res, '/admin/employees');
  const name = String(b.name || '').trim();
  const choice = await parseBranchChoice(String(b.branch || 'all'));
  const active = b.active ? 1 : 0;
  if (!name) return sendHtml(res, 400, await employeeEditPage(ctx, emp, {}, t(lang, 'err_name_required')));
  if (!choice) return sendHtml(res, 400, await employeeEditPage(ctx, emp, {}, t(lang, 'err_not_found')));
  // disabling invalidates live sessions via session_version bump and
  // returns his current customer to the waiting queue
  const bump = emp.active && !active ? 1 : 0;
  if (bump) await returnEmployeeTicketToWaiting(emp.id);
  await dbRun(`UPDATE employees SET name = ?, branch_id = ?, all_branches = ?, active = ?,
       session_version = session_version + ? WHERE id = ?`, name, choice.branch_id, choice.all_branches, active, bump, emp.id);
  return redirect(res, `/admin/employees/${emp.id}/edit?ok=saved`);
});
route('POST', '/admin/employees/:id/toggle', async (req, res, p, q, b, ctx) => {
  if (!await requireAdmin(req, res, ctx) || !guardCsrf(req, res, ctx, b)) return;
  const emp = await dbGet('SELECT * FROM employees WHERE id = ?', Number(p.id));
  if (emp) {
    if (emp.active) await returnEmployeeTicketToWaiting(emp.id);
    await dbRun('UPDATE employees SET active = ?, session_version = session_version + 1 WHERE id = ?', emp.active ? 0 : 1, emp.id);
  }
  return redirect(res, '/admin/employees?ok=done');
});
route('POST', '/admin/employees/:id/reset-password', async (req, res, p, q, b, ctx) => {
  if (!await requireAdmin(req, res, ctx) || !guardCsrf(req, res, ctx, b)) return;
  const { lang } = ctx;
  const emp = await dbGet('SELECT * FROM employees WHERE id = ?', Number(p.id));
  if (!emp) return redirect(res, '/admin/employees');
  const password = String(b.password || '');
  const password2 = String(b.password2 || '');
  if (password.length < 8) {
    return sendHtml(res, 400, await employeeEditPage(ctx, emp, {}, t(lang, 'err_password_short')));
  }
  if (password !== password2) {
    return sendHtml(res, 400, await employeeEditPage(ctx, emp, {}, t(lang, 'err_password_mismatch')));
  }
  const { salt, hash } = hashPassword(password);
  await dbRun(`UPDATE employees SET password_hash = ?, salt = ?,
       session_version = session_version + 1 WHERE id = ?`, hash, salt, emp.id);
  return redirect(res, `/admin/employees/${emp.id}/edit?ok=saved`);
});
route('POST', '/admin/employees/:id/delete', async (req, res, p, q, b, ctx) => {
  if (!await requireAdmin(req, res, ctx) || !guardCsrf(req, res, ctx, b)) return;
  await returnEmployeeTicketToWaiting(Number(p.id));
  await dbRun('DELETE FROM employees WHERE id = ?', Number(p.id));
  return redirect(res, '/admin/employees?ok=done');
});

route('GET', '/admin/settings', async (req, res, p, q, b, ctx) => {
  if (!await requireAdmin(req, res, ctx)) return;
  return sendHtml(res, 200, settingsPage(ctx, q));
});
route('POST', '/admin/settings', async (req, res, p, q, b, ctx) => {
  if (!await requireAdmin(req, res, ctx) || !guardCsrf(req, res, ctx, b)) return;
  await setSetting('brand_ar', String(b.brand_ar || '').trim() || getSetting('brand_ar'));
  await setSetting('brand_en', String(b.brand_en || '').trim());
  await setSetting('tagline_ar', String(b.tagline_ar || '').trim());
  await setSetting('tagline_en', String(b.tagline_en || '').trim());
  return redirect(res, '/admin/settings?ok=saved');
});
route('POST', '/admin/settings/password', async (req, res, p, q, b, ctx) => {
  if (!await requireAdmin(req, res, ctx) || !guardCsrf(req, res, ctx, b)) return;
  const { lang } = ctx;
  const admin = await dbGet('SELECT * FROM admins WHERE id = ?', ctx.admin.id);
  const current = String(b.current_password || '');
  const next = String(b.new_password || '');
  const next2 = String(b.new_password2 || '');
  if (!verifyPassword(current, admin.salt, admin.password_hash)) {
    return sendHtml(res, 400, settingsPage(ctx, {}, t(lang, 'err_current_password')));
  }
  if (next.length < 8) {
    return sendHtml(res, 400, settingsPage(ctx, {}, t(lang, 'err_password_short')));
  }
  if (next !== next2) {
    return sendHtml(res, 400, settingsPage(ctx, {}, t(lang, 'err_password_mismatch')));
  }
  const { salt, hash } = hashPassword(next);
  await dbRun('UPDATE admins SET password_hash = ?, salt = ? WHERE id = ?', hash, salt, admin.id);
  return redirect(res, '/admin/settings?ok=saved');
});
route('POST', '/admin/data/reset-today', async (req, res, p, q, b, ctx) => {
  if (!await requireAdmin(req, res, ctx) || !guardCsrf(req, res, ctx, b)) return;
  await dbRun('DELETE FROM tickets WHERE day = ?', todayStr());
  return redirect(res, '/admin/settings?ok=done');
});
route('POST', '/admin/data/clear-all', async (req, res, p, q, b, ctx) => {
  if (!await requireAdmin(req, res, ctx) || !guardCsrf(req, res, ctx, b)) return;
  await dbExec('DELETE FROM tickets; DELETE FROM appointments;');
  return redirect(res, '/admin/settings?ok=done');
});

// ---------- server ----------
function readBody(req) {
  return new Promise((resolve, reject) => {
    const chunks = [];
    let size = 0;
    req.on('data', (chunk) => {
      size += chunk.length;
      if (size > 200 * 1024) {
        reject(new Error('body too large'));
        req.destroy();
        return;
      }
      chunks.push(chunk);
    });
    req.on('end', () => {
      const raw = Buffer.concat(chunks).toString('utf8');
      const type = req.headers['content-type'] || '';
      if (type.includes('application/json')) {
        try { resolve(raw ? JSON.parse(raw) : {}); } catch { resolve({}); }
      } else {
        const out = {};
        for (const [k, v] of new URLSearchParams(raw)) out[k] = v;
        resolve(out);
      }
    });
    req.on('error', reject);
  });
}

const server = http.createServer(async (req, res) => {
  try {
    const url = new URL(req.url, 'http://localhost');
    const pathname = decodeURIComponent(url.pathname).replace(/\/+$/, '') || '/';
    const query = Object.fromEntries(url.searchParams);
    const cookies = parseCookies(req);

    // language: ?lang= wins and is remembered in a cookie
    let lang = query.lang === 'en' || query.lang === 'ar' ? query.lang
      : (cookies.lang === 'en' ? 'en' : 'ar');
    if (query.lang === 'en' || query.lang === 'ar') {
      res.setHeader('Set-Cookie', cookieHeader('lang', lang, { httpOnly: false, maxAge: 365 * 24 * 3600 }));
    }

    const sessionToken = cookies.session || null;
    const user = await verifySession(sessionToken);
    const ctx = {
      lang,
      user,
      admin: user && user.role === 'admin' ? user : null,
      employee: user && user.role === 'employee' ? user : null,
      sessionToken,
    };

    let matchedPath = false;
    for (const r of routes) {
      const m = r.regex.exec(pathname);
      if (!m) continue;
      matchedPath = true;
      if (r.method !== req.method) continue;
      const params = {};
      r.paramNames.forEach((name, i) => { params[name] = decodeURIComponent(m[i + 1]); });
      const body = req.method === 'POST' ? await readBody(req) : {};
      await r.handler(req, res, params, query, body, ctx);
      return;
    }
    if (matchedPath) {
      return sendHtml(res, 405, layout(lang, '405', `<div class="card">${esc(t(lang, 'err_not_found'))}</div>`));
    }
    return sendHtml(res, 404, layout(lang, '404', `<div class="card">${esc(t(lang, 'err_not_found'))}</div>`));
  } catch (err) {
    console.error(err);
    if (!res.headersSent) {
      sendHtml(res, 500, '<!DOCTYPE html><html lang="ar" dir="rtl"><body style="font-family:sans-serif;text-align:center;padding:40px"><h1>حصل خطأ، جرب تاني</h1></body></html>');
    } else {
      res.end();
    }
  }
});

if (require.main === module) {
  initDb()
    .then(() => {
      server.listen(PORT, '0.0.0.0', () => {
        console.log(`Queue system running on http://0.0.0.0:${PORT} ` +
          `(database: ${USE_PG ? 'PostgreSQL' : 'SQLite'})`);
        console.log(`Admin: http://localhost:${PORT}/admin`);
      });
    })
    .catch((err) => {
      console.error('Failed to initialize the database:', err);
      process.exit(1);
    });
}

module.exports = { translateSql, pgSslConfig };
