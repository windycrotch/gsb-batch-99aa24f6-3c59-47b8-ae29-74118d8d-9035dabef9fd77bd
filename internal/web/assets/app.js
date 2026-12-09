'use strict';

const state = {
  initialized: false,
  authenticated: false,
  role: '',
  username: '',
  keys: [],
  tokens: [],
  users: [],
  overview: null,
  settings: null,
  listeners: [],
  connect: null,
  connectData: null,
  connectSel: { client: 'cline', tokenId: null, addr: null },
  connectSecrets: {},
  alertChannelId: 'telegram',
  alertHistoryChannel: '',
  alertHistoryPages: [0],
  view: 'overview',
  viewRevision: 0,
  keyID: null,
  usageRange: '24h',
  usageTokenId: '',
  logOffset: 0,
  logTotal: 0,
  logFilter: { tokenId: '', protocol: '', statusGroup: '', from: '', to: '' },
  logSelected: null,
  logCanViewRequestText: false,
  serverToolStatsDays: '7',
  serverToolStatsUntil: '',
};

const app = document.getElementById('app');

/* ---------- HTTP ---------- */

async function api(path, opts = {}) {
  const headers = Object.assign({ 'X-Requested-With': 'naparnik-admin' }, opts.headers || {});
  if (opts.body && typeof opts.body !== 'string') {
    headers['Content-Type'] = 'application/json';
    opts.body = JSON.stringify(opts.body);
  }
  const res = await fetch(path, Object.assign({}, opts, { headers }));
  const text = await res.text();
  let data = null;
  try { data = text ? JSON.parse(text) : null; } catch (_) { data = { error: text }; }
  if (!res.ok) {
    const err = new Error((data && data.error) || ('HTTP ' + res.status));
    err.status = res.status;
    throw err;
  }
  return data;
}

/* ---------- утилиты ---------- */

const esc = (s) => String(s == null ? '' : s)
  .replace(/&/g, '&amp;').replace(/</g, '&lt;').replace(/>/g, '&gt;')
  .replace(/"/g, '&quot;');

function fmtNum(n) {
  if (n == null) return '—';
  return new Intl.NumberFormat('ru-RU').format(n);
}

function fmtPct(v) {
  if (v == null) return '—';
  return (Math.round(v * 10) / 10).toString().replace('.', ',') + '%';
}

// plural выбирает русскую форму слова по числу: 1 точка, 2 точки, 5 точек.
function plural(n, one, few, many) {
  const a = Math.abs(n) % 100;
  const b = a % 10;
  if (a > 10 && a < 20) return many;
  if (b > 1 && b < 5) return few;
  if (b === 1) return one;
  return many;
}

function fmtTime(iso) {
  if (!iso) return '—';
  const d = new Date(iso);
  if (isNaN(d)) return '—';
  // Собираем вручную: toLocaleString('ru-RU') ставит запятую между датой и временем.
  const p = (n) => String(n).padStart(2, '0');
  return `${p(d.getDate())}.${p(d.getMonth() + 1)} ${p(d.getHours())}:${p(d.getMinutes())}`;
}

function until(iso) {
  if (!iso) return '—';
  const ms = new Date(iso).getTime() - Date.now();
  if (isNaN(ms)) return '—';
  if (ms <= 0) return 'сброшено';
  const h = Math.floor(ms / 3600000);
  const m = Math.floor((ms % 3600000) / 60000);
  return h > 0 ? h + ' ч ' + m + ' мин' : m + ' мин';
}

function levelClass(v) {
  if (v == null) return '';
  if (v >= 95) return 'crit';
  if (v >= 80) return 'warn';
  return 'ok';
}

function bar(pct, cls) {
  const v = Math.min(100, Math.max(0, pct || 0));
  return '<div class="bar ' + (cls || levelClass(v)) + '"><span style="width:' + v + '%"></span></div>';
}

// Коды состояния ключа приходят из API Напарника — переводим их на русский.
const KEY_STATUS = {
  active: 'активен',
  unknown: 'не проверялся',
  error: 'ошибка',
  token_not_found: 'ключ не найден',
  invalid_token: 'ключ недействителен',
  no_token: 'ключ не принят',
  forbidden: 'нет доступа',
  unauthorized: 'не авторизован',
  connection_error: 'нет связи',
  disabled: 'отключён',
};

function statusLabel(code) {
  if (!code) return '—';
  return KEY_STATUS[code] || code;
}

// keyStatusText — статус ключа одной строкой: «активен», «отключён», «лимит исчерпан — …».
function keyStatusText(k) {
  if (k.disabled) return 'отключён';
  const label = k.status === 'active' ? 'активен' : statusLabel(k.status);
  return k.status_text ? label + ' — ' + k.status_text : label;
}

// Провайдеры = протоколы шлюза. Пусто — токен принимает любой.
const PROVIDERS = [
  { value: '', label: 'любой (по протоколу запроса)' },
  { value: 'openai', label: 'OpenAI Chat Completions' },
  { value: 'responses', label: 'OpenAI Responses' },
  { value: 'anthropic', label: 'Anthropic Messages' },
  { value: 'gemini', label: 'Gemini' },
];

function providerLabel(v) {
  const p = PROVIDERS.find((x) => x.value === v);
  return p ? p.label : (v || '—');
}

// Тарифы Напарника — фиксированный список.
const TARIFFS = ['Базовый', 'Проф', 'Корп'];

// tariffOpts отдаёт варианты для выпадающего списка, сохраняя нестандартное старое значение.
function tariffOpts(current) {
  const cur = (current || '').trim();
  const list = [{ value: '', label: '— не указан —' }].concat(TARIFFS.map((t) => ({ value: t, label: t })));
  if (cur && !TARIFFS.includes(cur)) list.push({ value: cur, label: cur });
  return list;
}

// ---------- выпадающий список ----------
// Нативный select в Windows рисует системный попап: он не стилизуется
// и может выехать за пределы окна. Поэтому список свой.

function ddHTML(id, opts, value, style, attrs) {
  const cur = opts.find((o) => o.value === value) || opts[0];
  return `<div class="dd" id="${id}" data-value="${esc(cur.value)}" style="${style || ''}" ${attrs || ''}>
    <button type="button" class="dd-btn" onclick="ddToggle('${id}', event)">
      <span class="dd-label">${esc(cur.label)}</span>
      <svg viewBox="0 0 24 24" stroke-width="2" stroke-linecap="round" stroke-linejoin="round"><path d="M6 9l6 6 6-6"/></svg>
    </button>
    <div class="dd-list" hidden>
      ${opts.map((o) => `<button type="button" class="dd-item${o.value === cur.value ? ' active' : ''}" data-value="${esc(o.value)}" onclick="ddPick('${id}', this)">${esc(o.label)}</button>`).join('')}
    </div>
  </div>`;
}

function ddToggle(id, ev) {
  ev.stopPropagation();
  const el = document.getElementById(id);
  if (!el) return;
  const list = el.querySelector('.dd-list');
  const willOpen = list.hidden;
  ddCloseAll();
  if (!willOpen) return;
  list.hidden = false;
  el.classList.add('open');
  const btn = el.querySelector('.dd-btn').getBoundingClientRect();
  const height = Math.min(240, list.scrollHeight);
  if (!el.closest('.console-dialog')) {
    list.classList.toggle('up', btn.bottom + height + 10 > window.innerHeight && btn.top > height + 10);
  }
}

function ddPick(id, item) {
  const el = document.getElementById(id);
  if (!el) return;
  el.dataset.value = item.dataset.value;
  el.querySelector('.dd-label').textContent = item.textContent;
  el.querySelectorAll('.dd-item').forEach((b) => b.classList.toggle('active', b === item));
  ddCloseAll();
  // Общий хук: страница может узнать о выборе через data-onchange на .dd.
  const hook = el.dataset.onchange;
  if (hook && typeof window[hook] === 'function') window[hook]();
}

function ddCloseAll() {
  document.querySelectorAll('.dd.open').forEach((el) => {
    el.classList.remove('open');
    const list = el.querySelector('.dd-list');
    if (list) list.hidden = true;
  });
}

function ddValue(id) {
  const el = document.getElementById(id);
  return el ? el.dataset.value : '';
}

document.addEventListener('click', ddCloseAll);
document.addEventListener('keydown', (ev) => { if (ev.key === 'Escape') ddCloseAll(); });

function toast(msg, isErr) {
  const el = document.createElement('div');
  el.className = 'card small';
  el.style.position = 'fixed';
  el.style.right = '20px';
  el.style.bottom = '20px';
  el.style.zIndex = 100;
  el.style.borderColor = isErr ? 'var(--crit)' : 'var(--ok)';
  el.textContent = msg;
  document.body.appendChild(el);
  setTimeout(() => el.remove(), 3200);
}

async function copy(text) {
  try {
    await navigator.clipboard.writeText(text);
    toast('Скопировано');
  } catch (_) {
    toast('Не удалось скопировать', true);
  }
}

// Тема: data-theme на <html>, выбор запоминается в localStorage.
const THEME_ICONS = {
  // Показываем иконку текущей темы: солнце — светлая, луна — тёмная.
  light: '<svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="1.7" stroke-linecap="round" stroke-linejoin="round"><circle cx="12" cy="12" r="4.2"/><path d="M12 2.5v2.2M12 19.3v2.2M4.2 4.2l1.6 1.6M18.2 18.2l1.6 1.6M2.5 12h2.2M19.3 12h2.2M4.2 19.8l1.6-1.6M18.2 5.8l1.6-1.6"/></svg>',
  dark: '<svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="1.7" stroke-linecap="round" stroke-linejoin="round"><path d="M20 14.5A8.5 8.5 0 0 1 9.5 4a8.5 8.5 0 1 0 10.5 10.5z"/></svg>',
};

function isLightTheme() {
  return document.documentElement.getAttribute('data-theme') === 'light';
}

// syncThemeButtons обновляет иконку и подсказку у всех переключателей темы.
function syncThemeButtons() {
  const light = isLightTheme();
  const title = light ? 'Включить тёмную тему' : 'Включить светлую тему';
  document.querySelectorAll('[data-theme-toggle]').forEach((btn) => {
    btn.innerHTML = light ? THEME_ICONS.light : THEME_ICONS.dark;
    btn.title = title;
    btn.setAttribute('aria-label', title);
  });
  const meta = document.querySelector('meta[name="theme-color"]');
  if (meta) meta.setAttribute('content', light ? '#f2f5f9' : '#141B25');
}

function toggleTheme() {
  const next = isLightTheme() ? 'dark' : 'light';
  document.documentElement.setAttribute('data-theme', next);
  try { localStorage.setItem('na-theme', next); } catch (_) { /* приватный режим */ }
  syncThemeButtons();
}

// Бургер-меню: на узких экранах сайдбар уезжает за край и открывается поверх контента.
function toggleNav() {
  const open = document.body.classList.toggle('nav-open');
  const btn = document.querySelector('.nav-toggle');
  if (btn) btn.setAttribute('aria-expanded', open ? 'true' : 'false');
}

function closeNav() {
  document.body.classList.remove('nav-open');
  const btn = document.querySelector('.nav-toggle');
  if (btn) btn.setAttribute('aria-expanded', 'false');
}

document.addEventListener('keydown', (e) => {
  if (e.key === 'Escape') { closeNav(); closeInfo(); }
});

// Клик мимо значка «i» закрывает пояснение.
document.addEventListener('click', (e) => {
  if (!e.target.closest('.info-wrap')) closeInfo();
});

// infoBtn — значок «i» с всплывающим пояснением: подсказки не занимают место на странице.
function infoBtn(html, label) {
  const title = esc(label || 'Пояснение');
  return `<span class="info-wrap">
    <button type="button" class="info-btn" aria-label="${title}" aria-expanded="false" onclick="toggleInfo(event)">i</button>
    <span class="info-pop" role="tooltip" hidden>${html}</span>
  </span>`;
}

// closeInfo закрывает все подсказки, кроме указанной.
function closeInfo(except) {
  document.querySelectorAll('.info-pop').forEach((pop) => {
    if (pop === except) return;
    pop.hidden = true;
    const btn = pop.parentElement.querySelector('.info-btn');
    if (btn) btn.setAttribute('aria-expanded', 'false');
  });
}

function toggleInfo(e) {
  e.preventDefault();
  e.stopPropagation();
  const btn = e.currentTarget;
  const pop = btn.closest('.info-wrap').querySelector('.info-pop');
  const willOpen = pop.hidden;
  closeInfo(pop);
  pop.hidden = !willOpen;
  btn.setAttribute('aria-expanded', willOpen ? 'true' : 'false');
}

// confirmDialog — подтверждение в стиле админки вместо нативного confirm().
// Возвращает Promise<boolean>: true — «ОК», false — отмена/Esc/клик по фону.
let dialogSequence = 0;

function consoleDialog(title, body, footer, { subtitle = '', compact = false } = {}) {
  const heading = 'dialog-title-' + (++dialogSequence);
  return `<section class="modal console-dialog${compact ? ' console-dialog-compact' : ''}"
      role="dialog" aria-modal="true" aria-labelledby="${heading}" tabindex="-1">
    <header class="console-dialog-header">
      <div><h2 id="${heading}">${esc(title)}</h2>${subtitle ? `<p class="muted small">${esc(subtitle)}</p>` : ''}</div>
      ${iconBtn('clear', 'Закрыть окно', { 'data-dialog-close': '' })}
    </header>
    <div class="console-dialog-body">${body}</div>
    ${footer ? `<footer class="console-dialog-footer">${footer}</footer>` : ''}
  </section>`;
}

function mountDialog(wrap, close, focus = '[data-dialog-close]') {
  wrap.closeDialog = close;
  wrap.returnFocus = document.activeElement;
  wrap.addEventListener('click', (event) => {
    if (event.target === wrap || event.target.closest('[data-dialog-close]')) close();
  });
  document.body.appendChild(wrap);
  (wrap.querySelector(focus) || wrap.querySelector('.console-dialog')).focus();
}

function removeDialog(wrap) {
  if (!wrap?.isConnected) return;
  const isTop = [...document.querySelectorAll('.modal-backdrop')].at(-1) === wrap;
  wrap.remove();
  if (isTop && wrap.returnFocus?.isConnected) wrap.returnFocus.focus({ preventScroll: true });
}

function showDialogError(wrap, message) {
  const error = wrap.querySelector('[data-dialog-error]');
  error.textContent = message;
  error.hidden = !message;
}

function syncDialogSwitch(input) {
  input.parentElement.querySelector('.switch-label').textContent = input.checked ? 'Включён' : 'Выключен';
}

document.addEventListener('keydown', (event) => {
  const wrap = [...document.querySelectorAll('.modal-backdrop')].at(-1);
  if (!wrap?.closeDialog) return;
  if (event.key === 'Escape' && !wrap.querySelector('.dd.open')) {
    event.preventDefault();
    wrap.closeDialog();
  }
  if (event.key !== 'Tab') return;
  const controls = [...wrap.querySelectorAll('button, input, select, textarea, a[href]')]
    .filter((el) => !el.disabled && el.tabIndex >= 0 && el.getClientRects().length);
  const first = controls[0];
  const last = controls.at(-1);
  if (!first) return;
  if (!controls.includes(document.activeElement) ||
      (event.shiftKey ? document.activeElement === first : document.activeElement === last)) {
    event.preventDefault();
    (event.shiftKey ? last : first).focus();
  }
}, true);

function confirmDialog({ title, text, ok, cancel, danger }) {
  return new Promise((resolve) => {
    const wrap = document.createElement('div');
    wrap.className = 'modal-backdrop';
    wrap.innerHTML = consoleDialog(title || 'Подтвердите действие',
      `<p class="muted">${esc(text || '')}</p>`,
      `<button type="button" class="btn ghost" data-act="cancel">${esc(cancel || 'Отмена')}</button>
       <button type="button" class="btn ${danger ? 'danger' : 'primary'}" data-act="ok">${esc(ok || 'Подтвердить')}</button>`,
      { compact: true });
    const close = (val) => {
      removeDialog(wrap);
      resolve(val);
    };
    wrap.addEventListener('click', (e) => {
      const act = e.target.closest('[data-act]');
      if (act) close(act.dataset.act === 'ok');
    });
    mountDialog(wrap, () => close(false), danger ? '[data-act="cancel"]' : '[data-act="ok"]');
  });
}

/* ---------- запуск ---------- */

async function boot() {
  try {
    const s = await api('/api/state');
    state.initialized = s.initialized;
    state.authenticated = s.authenticated;
    state.role = s.role;
    state.username = s.username;
  } catch (_) {
    state.initialized = true;
    state.authenticated = false;
  }
  if (!state.initialized) return renderSetup();
  if (!state.authenticated) return renderLogin();
  await renderShell();
}

function renderSetup() {
  app.innerHTML = `
    <div class="login card setup-card">
      <div class="login-head">
        <div class="login-logo">${LOGO}</div>
        <div class="login-title">Напарник</div>
        <div class="login-sub">Админка шлюза</div>
      </div>
      <h1>Первый запуск</h1>
      <p class="muted small" id="setup-help">Задайте пароль администратора длиной не менее 6 символов.</p>
      <form class="grid setup-form" method="post" onsubmit="event.preventDefault(); setupPassword(this)">
        <label>Пароль<input id="pw" type="password" autocomplete="new-password" aria-describedby="setup-help" required></label>
        <label>Повторите пароль<input id="pw2" type="password" autocomplete="new-password" required></label>
        <div class="error" id="err" role="alert"></div>
        <button type="submit" class="btn primary login-submit">Сохранить и войти</button>
      </form>
    </div>`;
}

async function setupPassword(form) {
  const submit = form.querySelector('button[type="submit"]');
  if (submit.disabled) return;
  const pw = form.querySelector('#pw').value;
  const confirmation = form.querySelector('#pw2');
  const err = form.querySelector('#err');
  if (pw !== confirmation.value) {
    err.textContent = 'Пароли не совпадают';
    confirmation.focus();
    return;
  }
  err.textContent = '';
  submit.disabled = true;
  try {
    await api('/api/password', { method: 'POST', body: { password: pw } });
    await boot();
  } catch (e) {
    err.textContent = e.message;
  } finally {
    submit.disabled = false;
  }
}

function renderLogin() {
  app.innerHTML = `
    <div class="login card">
      <div class="login-head">
        <div class="login-logo">${LOGO}</div>
        <div class="login-title">Напарник</div>
        <div class="login-sub">Админка шлюза</div>
      </div>
      <h1>Вход в админку</h1>
      <form class="grid" onsubmit="event.preventDefault(); login()">
        <label>Логин<input id="login-name" placeholder="admin" autocomplete="username"></label>
        <label>Пароль<input id="pw" type="password" autocomplete="current-password" required></label>
        <button type="submit" class="btn login-submit">Войти</button>
        <div class="error" id="err"></div>
      </form>
    </div>`;
  document.getElementById('pw').focus();
}

async function login() {
  const pw = document.getElementById('pw').value;
  const username = document.getElementById('login-name').value.trim();
  try {
    await api('/api/login', { method: 'POST', body: { username, password: pw } });
    await boot();
  } catch (e) {
    document.getElementById('err').textContent = e.message;
  }
}

async function logout() {
  await api('/api/logout', { method: 'POST' });
  location.reload();
}

function openPasswordDialog() {
  if (document.getElementById('password-modal')) return;
  const wrap = document.createElement('div');
  wrap.className = 'modal-backdrop';
  wrap.id = 'password-modal';
  wrap.innerHTML = consoleDialog('Сменить пароль', `
    <form id="password-form" class="grid" method="post">
      <input type="hidden" name="username" autocomplete="username" value="${esc(state.username)}">
      <label>Текущий пароль<input name="current_password" type="password" autocomplete="current-password" required></label>
      <label>Новый пароль<input name="password" type="password" autocomplete="new-password" minlength="6" required></label>
      <label>Повторите новый пароль<input name="confirmation" type="password" autocomplete="new-password" required></label>
      <p class="field-error" data-dialog-error role="alert" hidden></p>
    </form>`,
    `<button type="button" class="btn" data-dialog-close>Отмена</button>
    <button type="submit" form="password-form" class="btn primary">Сохранить</button>`,
    { subtitle: state.username, compact: true });
  const form = wrap.querySelector('form');
  const submit = wrap.querySelector('button[type="submit"]');
  form.addEventListener('submit', async (event) => {
    event.preventDefault();
    if (submit.disabled) return;
    const { current_password, password, confirmation } = form.elements;
    if (password.value !== confirmation.value) {
      showDialogError(wrap, 'Новые пароли не совпадают');
      confirmation.focus();
      return;
    }
    showDialogError(wrap, '');
    submit.disabled = true;
    try {
      await api('/api/password', { method: 'PUT', body: { current_password: current_password.value, password: password.value } });
      removeDialog(wrap);
      toast('Пароль изменён');
    } catch (e) {
      showDialogError(wrap, e.message);
    } finally {
      submit.disabled = false;
    }
  });
  mountDialog(wrap, () => { if (!submit.disabled) removeDialog(wrap); }, '[name="current_password"]');
}

/* ---------- каркас ---------- */

const ICONS = {
  overview: '<rect x="3" y="3" width="7" height="7" rx="1.5"/><rect x="14" y="3" width="7" height="7" rx="1.5"/><rect x="3" y="14" width="7" height="7" rx="1.5"/><rect x="14" y="14" width="7" height="7" rx="1.5"/>',  keys: '<circle cx="8" cy="8" r="4"/><path d="M11 11l9 9M17 17l2-2M20 20l2-2"/>',
  tokens: '<path d="M4 8a2 2 0 0 1 2-2h7l6 6-7 7-8-8z"/><circle cx="8.5" cy="9.5" r="1.2"/>',
  users: '<circle cx="12" cy="7" r="3"/><path d="M5 21v-2a7 7 0 0 1 14 0v2"/>',
  sessions: '<path d="M4 6h16M4 12h16M4 18h10"/>',
  logs: '<path d="M6 3h9l4 4v14H6z"/><path d="M9 12h6M9 16h6"/>',
  'tool-stats': '<path d="M4 19h16M7 15v-4M12 15V5M17 15V8"/>',
  alerts: '<path d="M18 8a6 6 0 0 0-12 0c0 7-3 7-3 9h18c0-2-3-2-3-9M10 21h4"/>',
  listeners: '<circle cx="12" cy="12" r="2.2"/><path d="M8.4 8.4a5.1 5.1 0 0 0 0 7.2M5.6 5.6a9.1 9.1 0 0 0 0 12.8"/><path d="M8.4 8.4a5.1 5.1 0 0 0 0 7.2M5.6 5.6a9.1 9.1 0 0 0 0 12.8" transform="translate(24 0) scale(-1 1)"/>',
  settings: '<path d="M4 7h9M17 7h3M4 17h3M11 17h9"/><circle cx="15" cy="7" r="2"/><circle cx="9" cy="17" r="2"/>',
  connect: '<rect x="3" y="4" width="18" height="16" rx="2"/><path d="M7 9l3 3-3 3M12 15h5"/>',
};

// Логотип из Naparnik Admin Brand Kit v1.0: горизонтальный в сайдбаре и на входе,
// знак NA — в свёрнутом (узком) сайдбаре. Версия под тему выбирается в CSS.
const LOGO = `<span class="brand-logo" aria-hidden="true">
  <img class="bl bl-full bl-dark" src="/brand/logo-dark.svg" alt="Naparnik Admin">
  <img class="bl bl-full bl-light" src="/brand/logo-light.svg" alt="">
  <img class="bl bl-sym bl-dark" src="/brand/symbol-dark.svg" alt="">
  <img class="bl bl-sym bl-light" src="/brand/symbol-light.svg" alt="">
</span>`;

const VIEWS = [
  { group: 'Доступ', items: [['keys', 'Ключи'], ['tokens', 'Токены'], ['users', 'Пользователи']] },
  { group: 'Мониторинг', items: [['overview', 'Обзор'], ['logs', 'Журнал'], ['tool-stats', 'Инструменты'], ['sessions', 'Сессии'], ['alerts', 'Уведомления']] },
  { group: 'Система', items: [['listeners', 'Слушатели'], ['settings', 'Настройки'], ['connect', 'Подключение']] },
];

const USER_VIEWS = new Set(['keys', 'tokens', 'key', 'logs']);

function navButton(id, title) {
  return `<button data-view="${id}" onclick="go('${id}')">
    <svg viewBox="0 0 24 24" fill="none" stroke-width="1.7" stroke-linecap="round" stroke-linejoin="round">${ICONS[id] || ''}</svg>
    <span>${title}</span>
  </button>`;
}

function consoleChoiceButton(choice, selected, handler, panelId = '') {
  return `<button type="button" class="console-client" data-choice="${choice.id}" aria-pressed="${selected}"
      ${panelId ? `aria-controls="${panelId}"` : ''} onclick="${handler}(this.dataset.choice)">
    <span>${esc(choice.name)}</span><span class="console-choice-indicator" aria-hidden="true">›</span>
  </button>`;
}

async function renderShell() {
  app.innerHTML = `
    <div class="layout">
      <aside class="sidebar" id="sidebar">
        <div class="brand">${LOGO}</div>
        <div class="nav">
          ${VIEWS.map((v) => {
            const items = v.items.filter(([id]) => state.role === 'admin' || USER_VIEWS.has(id));
            return items.length ? `<div class="nav-group">${v.group}</div>${items.map(([id, t]) => navButton(id, t)).join('')}` : '';
          }).join('')}
        </div>
      </aside>
      <div class="nav-backdrop" id="navBackdrop" onclick="closeNav()"></div>
      <div class="content">
        <header class="topbar">
          <button class="nav-toggle" onclick="toggleNav()" aria-label="Открыть меню" aria-controls="sidebar" aria-expanded="false">
            <svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="1.8" stroke-linecap="round"><path d="M4 7h16M4 12h16M4 17h16"/></svg>
          </button>
          <div class="topbar-logo">${LOGO}</div>
          <span class="muted small">${esc(state.username)}</span>
          ${iconBtn('lock', 'Сменить пароль', 'openPasswordDialog()')}
          <button class="theme-toggle" data-theme-toggle onclick="toggleTheme()"></button>
          ${iconBtn('logOut', 'Выйти', 'logout()')}
        </header>
        <main class="main" id="main"></main>
      </div>
    </div>`;
  syncThemeButtons();
  await go(state.view);
}

async function go(view) {
  if (state.role !== 'admin' && !USER_VIEWS.has(view)) view = 'keys';
  state.view = view;
  const revision = ++state.viewRevision;
  closeNav();
  document.querySelectorAll('.nav button').forEach((b) => {
    b.classList.toggle('active', b.dataset.view === (view === 'alert-history' ? 'alerts' : view));
  });
  const main = document.getElementById('main');
  main.innerHTML = '<p class="muted">Загрузка…</p>';
  try {
    if (view === 'overview') await renderOverview(main, revision);
    else if (view === 'keys') await renderKeys(main, revision);
    else if (view === 'tokens') await renderTokens(main, revision);
    else if (view === 'users') await renderUsers(main, revision);
    else if (view === 'sessions') await renderSessions(main, revision);
    else if (view === 'logs') await renderLogs(main, revision);
    else if (view === 'tool-stats') await renderServerToolStats(main, revision);
    else if (view === 'alerts') await renderAlerts(main, revision);
    else if (view === 'alert-history') await renderAlertHistory(main, revision);
    else if (view === 'listeners') await renderListeners(main, revision);
    else if (view === 'settings') await renderSettings(main, revision);
    else if (view === 'connect') await renderConnect(main, revision);
    else if (view === 'key') await renderKeyUsage(main, revision);
  } catch (e) {
    if (revision === state.viewRevision) main.innerHTML = '<div class="card error">' + esc(e.message) + '</div>';
  }
}

/* ---------- обзор ---------- */

async function renderOverview(main, revision = state.viewRevision) {
  const [ov, errors] = await Promise.all([
    api('/api/overview'),
    api('/api/logs?status_group=errors&hours=24&limit=4'),
  ]);
  if (state.view !== 'overview' || revision !== state.viewRevision) return;
  state.overview = ov;
  state.overviewErrors = errors.entries || [];
  const keys = [...(ov.keys || [])].sort((a, b) => {
    const used = (k) => k.key.disabled || !k.current ? -1 : Math.max(k.current.used_5h, k.current.used_week);
    return used(b) - used(a);
  });
  const buckets = ov.activity || [];
  const max = Math.max(1, ...buckets.map((b) => b.requests));
  const timeLabel = (iso) => new Date(iso).toLocaleTimeString('ru-RU', { hour: '2-digit', minute: '2-digit' });
  const errorRate = ov.requests_today ? fmtPct(ov.errors_today * 100 / ov.requests_today) : '—';

  main.innerHTML = `
    <header class="row page-heading">
      <h1>Обзор</h1>
      <span class="badge ${ov.gateway_enabled ? 'ok' : ''}">${ov.gateway_enabled ? 'Шлюз включён' : 'Шлюз выключен'}</span>
    </header>
    <div class="console-summary" aria-label="Последние 24 часа">
      <div><span>Запросы за 24 ч</span><strong>${fmtNum(ov.requests_today)}</strong></div>
      <div><span>Ошибки за 24 ч</span><strong>${errorRate}</strong><small>${fmtNum(ov.errors_today)} записей</small></div>
      <div><span>Задержка p95 за 24 ч</span><strong>${fmtLogLatency(ov.p95_latency_ms)}</strong></div>
    </div>
    <div class="console-overview-grid">
      <section class="card console-panel">
        <div class="row card-head"><h2>Нагрузка</h2><span class="spacer"></span><span class="muted small">${fmtNum(ov.total_tokens_today)} токенов за 24 ч</span></div>
        <div class="overview-activity" role="group" aria-label="Запросы за последние сутки. Столбик открывает журнал за выбранный интервал.">
          ${buckets.map((b) => {
            const start = new Date(b.from);
            const end = new Date(b.until);
            const text = `Открыть журнал: ${fmtTime(start)}–${fmtTime(end)} · ${fmtNum(b.requests)} запросов`;
            return `<button type="button" data-from="${esc(b.from)}" data-until="${esc(b.until)}" title="${esc(text)}" aria-label="${esc(text)}"
              onclick="openActivityInterval(this.dataset.from, this.dataset.until)"><i aria-hidden="true" style="--activity-height:${b.requests / max * 100}%"></i></button>`;
          }).join('')}
        </div>
        <div class="row overview-axis muted small">${buckets.filter((_, i) => i % 3 === 0).map((b) => `<span>${timeLabel(b.from)}</span>`).join('')}<span>Сейчас</span></div>
      </section>
      <section class="card console-panel overview-budgets">
        <div class="row card-head"><h2>Лимиты ключей</h2><span class="spacer"></span><button class="btn ghost" onclick="go('keys')">${keys.length ? 'Все ключи' : 'Добавить ключ'}</button></div>
        ${keys.length ? keys.slice(0, 3).map(overviewBudget).join('') : '<p class="muted">Ключей пока нет.</p>'}
      </section>
      ${gatewayHealthHTML(ov.health)}
    </div>
    <section class="console-incidents">
      <div class="row card-head"><h2>Последние ошибки</h2><span class="spacer"></span><button class="btn ghost" onclick="openErrorJournal()">Все ошибки</button></div>
      ${state.overviewErrors.length ? `
        <table aria-label="Последние ошибки"><thead><tr><th>Время</th><th>Причина</th><th>Код</th></tr></thead>
          <tbody>${state.overviewErrors.map((e) => `<tr><td>${fmtTime(e.ts)}</td>
            <td><button class="console-link" onclick="openErrorJournal(${e.id})">${esc(logErrorLabel(e))}</button></td>
            <td><span class="badge crit">${e.status}</span></td></tr>`).join('')}</tbody>
        </table>` : '<p class="muted">За последние 24 часа ошибок в журнале нет.</p>'}
    </section>`;
}

const LOG_ERROR_CAUSES = {
  upstream: 'Связь или ошибка API 1С',
  timeout: 'Таймаут',
  limit: 'Лимит или тариф',
  stream: 'Сбой потока SSE',
  recovery: 'Ожидание восстановления',
  other: 'Прочие ошибки',
};

const LOG_TRACE_GROUPS = { queue: 'С замером очереди', recovery: 'Попытки восстановления' };

function gatewayHealthHTML(health) {
  if (!health) return '';
  const { hour, day } = health;
  const recovery = (window) => window.recovery_attempts
    ? `${fmtNum(window.recovered)} из ${fmtNum(window.recovery_attempts)} · ${fmtPct(window.recovered / window.recovery_attempts * 100)}`
    : '—';
  const rows = [
    { label: 'Запросы', value: w => fmtNum(w.requests) },
    { label: 'Среднее ожидание в очереди', value: w => w.queue_samples ? fmtLogLatency(Math.round(w.queue_ms / w.queue_samples)) : '—', trace: 'queue' },
    { label: 'Восстановленные ответы', value: recovery, trace: 'recovery' },
    ...Object.entries(LOG_ERROR_CAUSES).map(([cause, label]) => ({ label, cause, value: w => fmtNum(w.errors[cause] || 0) })),
  ];
  const link = (row, window, period, text) => `<button type="button" class="console-link"
    data-cause="${row.cause || ''}" data-trace="${row.trace || ''}" data-from="${esc(window.from)}" data-until="${esc(window.until)}"
    aria-label="${esc('Открыть журнал: ' + row.label + ' ' + period)}"
    onclick="openActivityInterval(this.dataset.from, this.dataset.until, 0, 0, this.dataset.cause, this.dataset.trace)">${esc(text)}</button>`;
  return `<section class="card console-panel gateway-health">
    <h2>Здоровье шлюза ${infoBtn('Число открывает журнал за выбранный период, название строки — за сутки. Очередь усредняется по запросам с замером. Доля восстановления считается по попыткам с отметкой о восстановлении или ожидании восстановления.', 'Как рассчитано здоровье шлюза')}</h2>
    <div class="console-table-scroll"><table aria-label="Здоровье шлюза">
      <thead><tr><th>Показатель</th><th>Последний час</th><th>Последние сутки</th></tr></thead>
      <tbody>
        ${rows.map(row => `<tr><th scope="row">${link(row, day, 'за сутки', row.label)}</th>
          <td>${link(row, hour, 'за последний час', row.value(hour))}</td>
          <td>${link(row, day, 'за сутки', row.value(day))}</td></tr>`).join('')}
      </tbody>
    </table></div>
  </section>`;
}

function overviewBudget(k) {
  const c = k.current;
  return `<div class="overview-budget">
    <div class="row"><button class="console-link" onclick="openKey(${k.key.id})">${esc(k.key.name)}</button>
      <span class="spacer"></span>
      ${k.key.disabled ? '<span class="muted small">Отключён</span>' : k.level === 'crit' ? '<span class="badge crit">Лимит</span>' : k.level === 'warn' ? '<span class="badge warn">Высокий расход</span>' : ''}
    </div>
    ${c ? `<div class="row muted small"><span>5 часов · ${fmtPct(c.used_5h)}</span><span>Неделя · ${fmtPct(c.used_week)}</span></div>
      ${bar(c.used_5h, k.level)}<span class="muted small">Сброс окна через ${until(c.resets_5h)}</span>`
      : '<p class="muted small">Бюджет ещё не измерен</p>'}
  </div>`;
}

/* ---------- ключи ---------- */

function openConsoleForm(id) {
  const form = document.getElementById(id);
  if (!form) return;
  form.hidden = false;
  form.querySelector('input')?.focus();
}

async function renderKeys(main, revision) {
  const [keys, tokens, users] = await Promise.all([
    api('/api/keys'), api('/api/tokens'), state.role === 'admin' ? api('/api/users') : [],
  ]);
  if (revision !== state.viewRevision) return;
  state.keys = keys;
  state.tokens = tokens;
  state.users = users;

  main.innerHTML = `
    <header class="row page-heading">
      <h1>Ключи Напарника</h1>
      <button type="button" class="btn primary" onclick="openConsoleForm('console-add-key')">Добавить ключ</button>
    </header>
    <section class="card console-panel console-entry" id="console-add-key" ${keys.length ? 'hidden' : ''}>
      <div class="row card-head"><h2>Новый ключ</h2></div>
      ${keyUsageNote()}
      <div class="console-form-grid">
        <label>Название<input id="kname" placeholder="Например, «Отдел разработки»"></label>
        <label>Ключ<input id="kkey" type="password" autocomplete="off" placeholder="Ключ из code.1c.ai"></label>
        <label>Тариф${ddHTML('ktariff', tariffOpts(''), '')}</label>
        ${keyOwnersField('kowners', [])}
        <button type="button" class="btn primary" onclick="addKey()">Сохранить ключ</button>
      </div>
    </section>
    <div class="card console-panel console-table-scroll console-entity-table">
      <table>
        <thead><tr><th>Название</th><th>Статус</th><th>Тариф</th><th>Токенов</th><th>Действия</th></tr></thead>
        <tbody>
          ${keys.map((k) => {
            const dot = k.disabled
              ? ['crit', 'отключён']
              : (k.status === 'active' ? ['ok', 'активен'] : ['warn', statusLabel(k.status)]);
            const tip = dot[1] + (k.status_text ? ': ' + k.status_text : '');
            return `
            <tr>
              <td><button type="button" class="console-link" onclick="openKey(${k.id})">${esc(k.name)}</button>
                ${state.role === 'admin' ? `<span class="small muted entity-key-hint">${esc(keyOwnerNames(k.owner_ids))}</span>` : ''}</td>
              <td><span class="badge ${dot[0]}" title="${esc(tip)}">${esc(dot[1])}</span></td>
              <td class="small muted" data-label="Тариф">${esc(k.tariff_label || '—')}</td>
              <td data-label="Токенов">${tokens.filter((t) => t.key_id === k.id).length}</td>
              <td class="actions">
                ${iconBtn('refresh', 'Обновить бюджет', `refreshKey(${k.id})`)}
                ${iconBtn('chart', 'Статистика', `openKey(${k.id})`)}
                ${iconBtn('edit', 'Изменить название, тариф или ключ', `openKeyEdit(${k.id})`)}
                ${iconBtn(k.disabled ? 'powerOn' : 'powerOff', k.disabled ? 'Включить' : 'Отключить', `toggleKey(${k.id}, ${!k.disabled})`)}
                ${iconBtn('trash', 'Удалить', `deleteKey(${k.id})`, 'danger')}
              </td>
            </tr>`;
          }).join('') || '<tr><td colspan="5" class="muted">Пока нет ключей</td></tr>'}
        </tbody>
      </table>
    </div>`;
}

function keyOwnerNames(ownerIDs) {
  const names = state.users.filter((u) => ownerIDs.includes(u.id)).map((u) => u.username);
  return names.length ? names.join(', ') : 'Администраторы';
}

function keyOwnersField(id, ownerIDs) {
  if (state.role !== 'admin') return '';
  return `<fieldset id="${id}" class="key-owners">
    <legend>Владельцы</legend>
    <p class="muted small">Без выбранных владельцев ключ доступен администраторам.</p>
    <div class="key-owner-options">
      ${state.users.map((u) => `<label class="inline-label dialog-checkbox">
        <input type="checkbox" value="${u.id}" ${ownerIDs.includes(u.id) ? 'checked' : ''}>
        <span>${esc(u.username)}${u.disabled ? ' (отключён)' : ''}</span>
      </label>`).join('') || '<span class="muted small">Сначала создайте пользователя.</span>'}
    </div>
  </fieldset>`;
}

function readKeyOwners(id) {
  const field = document.getElementById(id);
  if (!field) return undefined;
  return [...field.querySelectorAll('input:checked')].map((checkbox) => Number(checkbox.value));
}

const USER_ROLES = { user: 'Пользователь', admin: 'Администратор' };

function userRoleOptions(role) {
  return Object.entries(USER_ROLES).map(([id, label]) =>
    `<option value="${id}" ${id === role ? 'selected' : ''}>${label}</option>`).join('');
}

async function renderUsers(main, revision) {
  const users = await api('/api/users');
  if (revision !== state.viewRevision) return;
  state.users = users;
  main.innerHTML = `
    <header class="row page-heading"><h1>Пользователи</h1></header>
    <section class="card console-panel">
      <div class="row card-head"><h2>Новый пользователь</h2></div>
      <form class="console-form-grid" onsubmit="event.preventDefault(); createDashboardUser(this)">
        <label>Логин<input name="username" autocomplete="off" required maxlength="64"></label>
        <label>Пароль<input name="password" type="password" autocomplete="new-password" required minlength="6"></label>
        <label>Роль<select name="role">${userRoleOptions('user')}</select></label>
        <label class="inline-label dialog-checkbox">
          <input type="checkbox" name="can_view_request_text">
          <span>Видеть текст запроса</span>
        </label>
        <button type="submit" class="btn primary">Создать</button>
      </form>
    </section>
    <div class="card console-panel console-table-scroll console-entity-table">
      <table>
        <thead><tr><th>Логин</th><th>Роль</th><th>Статус</th><th>Действия</th></tr></thead>
        <tbody>
          <tr><td>admin</td><td>Администратор</td><td>Встроенная учётная запись</td><td></td></tr>
          ${users.map((u) => `<tr>
            <td>${esc(u.username)}</td><td>${USER_ROLES[u.role]}</td>
            <td>${u.disabled ? 'Отключён' : 'Активен'}</td>
            <td>${iconBtn('edit', 'Изменить пользователя', `openDashboardUser(${u.id})`)}</td>
          </tr>`).join('')}
        </tbody>
      </table>
    </div>`;
}

async function createDashboardUser(form) {
  const submit = form.querySelector('button[type="submit"]');
  submit.disabled = true;
  try {
    const body = Object.fromEntries(new FormData(form));
    body.can_view_request_text = form.elements.can_view_request_text.checked;
    await api('/api/users', { method: 'POST', body });
    toast('Пользователь создан');
    await go('users');
  } catch (e) {
    toast(e.message, true);
  } finally {
    submit.disabled = false;
  }
}

function openDashboardUser(id) {
  const u = state.users.find((user) => user.id === id);
  if (!u || document.getElementById('user-modal')) return;
  const wrap = document.createElement('div');
  wrap.className = 'modal-backdrop';
  wrap.id = 'user-modal';
  wrap.innerHTML = consoleDialog('Изменить пользователя', `
    <div class="dialog-form-grid">
      <label>Роль<select id="user-role">${userRoleOptions(u.role)}</select></label>
      <label>Новый пароль<input id="user-password" type="password" autocomplete="new-password" placeholder="Оставьте пустым, чтобы сохранить"></label>
      <label class="inline-label dialog-checkbox">
        <input type="checkbox" id="user-disabled" ${u.disabled ? 'checked' : ''}>
        <span>Отключить вход</span>
      </label>
      <label class="inline-label dialog-checkbox">
        <input type="checkbox" id="user-view-request-text" ${u.can_view_request_text ? 'checked' : ''}>
        <span>Видеть текст запроса</span>
      </label>
    </div>
    <p class="field-error" data-dialog-error role="alert" hidden></p>`,
    `<button type="button" class="btn primary" data-dialog-save onclick="saveDashboardUser(${id})">Сохранить</button>`,
    { subtitle: u.username });
  mountDialog(wrap, () => removeDialog(wrap), '#user-role');
}

async function saveDashboardUser(id) {
  const wrap = document.getElementById('user-modal');
  if (!wrap) return;
  const submit = wrap.querySelector('[data-dialog-save]');
  submit.disabled = true;
  const body = {
    role: wrap.querySelector('#user-role').value,
    disabled: wrap.querySelector('#user-disabled').checked,
    can_view_request_text: wrap.querySelector('#user-view-request-text').checked,
  };
  const password = wrap.querySelector('#user-password').value;
  if (password) body.password = password;
  try {
    await api('/api/users/' + id, { method: 'PATCH', body });
    removeDialog(wrap);
    toast('Пользователь сохранён');
    await boot();
  } catch (e) {
    showDialogError(wrap, e.message);
  } finally {
    submit.disabled = false;
  }
}

const ACTION_ICONS = {
  refresh: '<path d="M20 12a8 8 0 1 1-2.3-5.6"/><path d="M20 4v4.5h-4.5"/>',
  clear: '<path d="m6 6 12 12M18 6 6 18"/>',
  check: '<path d="m5 12 4 4L19 6"/>',
  plus: '<path d="M12 5v14M5 12h14"/>',
  save: '<path d="M5 4h12l3 3v13H4V4zM8 4v6h8V4M8 20v-6h8v6"/>',
  logIn: '<path d="M12 4h7v16h-7M4 12h11m-4-4 4 4-4 4"/>',
  logOut: '<path d="M12 4H5v16h7m-1-8h9m-4-4 4 4-4 4"/>',
  back: '<path d="M20 12H4m6-6-6 6 6 6"/>',
  unlink: '<path d="m18.84 12.25 1.72-1.71a4.3 4.3 0 0 0-6.1-6.1l-1.71 1.72m-7.58 5.59-1.72 1.71a4.3 4.3 0 0 0 6.1 6.1l1.71-1.72M8 2v2M2 8h2m12 12v2m4-6h2"/>',
  upload: '<path d="M12 15V4m-4 4 4-4 4 4M5 19h14"/>',
  unlock: '<rect x="5" y="11" width="14" height="9" rx="2"/><path d="M8 11V8a4 4 0 0 1 7-2.7"/>',
  chart: '<path d="M4 19V5"/><path d="M4 19h16"/><path d="M8 16v-4M12 16V8M16 16v-6"/>',
  edit: '<path d="M4 20h4l10-10-4-4L4 16z"/><path d="M14 6l4 4"/>',
  powerOff: '<path d="M12 4v8"/><path d="M7.5 7a7 7 0 1 0 9 0"/>',
  powerOn: '<path d="M12 4v8"/><path d="M7.5 7a7 7 0 1 0 9 0"/><path d="M9 13l2 2 4-4"/>',
  trash: '<path d="M4 7h16"/><path d="M9 7V5h6v2"/><path d="M6 7l1 13h10l1-13"/>',
  revoke: '<circle cx="12" cy="12" r="8"/><path d="M6.4 17.6L17.6 6.4"/>',
  copy: '<rect x="9" y="9" width="11" height="11" rx="2"/><path d="M5 15V5h10"/>',
  download: '<path d="M12 4v10"/><path d="M8 11l4 4 4-4"/><path d="M5 19h14"/>',
  prev: '<path d="M14.5 5l-7 7 7 7"/>',
  next: '<path d="M9.5 5l7 7-7 7"/>',
  eye: '<path d="M2 12s3.6-6 10-6 10 6 10 6-3.6 6-10 6-10-6-10-6z"/><circle cx="12" cy="12" r="3"/>',
  rotate: '<path d="M20 12a8 8 0 1 1-2.34-5.66"/><path d="M20 3.5V9h-5.5"/>',
  lock: '<rect x="5" y="11" width="14" height="9" rx="2"/><path d="M8 11V8a4 4 0 0 1 8 0v3"/>',
  deltas: '<path d="M4 12h2.5M10.75 12h2.5M17.5 12H20"/>',
  final: '<rect x="4" y="7" width="16" height="10" rx="2" fill="currentColor" stroke="none" opacity=".45"/><rect x="4" y="7" width="16" height="10" rx="2"/>',
  auto: '<path d="M7 8h9"/><path d="M13 5l3 3-3 3"/><path d="M17 16H8"/><path d="M11 13l-3 3 3 3"/>',
};

function iconBtn(name, title, action, variant, disabled) {
  const attrs = typeof action === 'string' ? { onclick: action } : action;
  const act = disabled ? 'disabled' : Object.entries(attrs).map(([key, value]) => `${key}="${esc(value)}"`).join(' ');
  const style = variant === 'primary' ? 'primary' : `ghost ${variant || ''}`;
  return `<button type="button" class="btn icon ${style}" title="${esc(title)}" aria-label="${esc(title)}" ${act}>
    <svg aria-hidden="true" viewBox="0 0 24 24" fill="none" stroke-width="1.8" stroke-linecap="round" stroke-linejoin="round">${ACTION_ICONS[name] || ''}</svg>
  </button>`;
}

// iconSvg — та же иконка, но без кнопки: для ячеек таблиц.
function iconSvg(name) {
  return `<svg class="ico" viewBox="0 0 24 24" fill="none" stroke-width="1.8" stroke-linecap="round" stroke-linejoin="round">${ACTION_ICONS[name] || ''}</svg>`;
}

// streamIcon — режим потока картинкой: пунктир (по кускам), блок (целиком), стрелки (по умолчанию).
function streamIcon(mode) {
  if (mode === 'deltas') {
    return `<span title="deltas — каждое подтверждённое сообщение сразу, по мере готовности">${iconSvg('deltas')}</span>`;
  }
  if (mode === 'final') {
    return `<span title="final — ответ приходит целиком в конце">${iconSvg('final')}</span>`;
  }
  return `<span title="как в настройках шлюза">${iconSvg('auto')}</span>`;
}

function keyUsageNote() {
  return `<p class="key-usage-note muted small">Используйте ключ, выданный вам или вашей организации в рамках тарифа. Шлюз отправляет запросы, включая фрагменты кода, в API Напарника. <a href="https://code.1c.ai/user_agreement/" target="_blank" rel="noopener noreferrer">Пользовательское соглашение 1С</a></p>`;
}

async function addKey() {
  const name = document.getElementById('kname').value.trim();
  const key = document.getElementById('kkey').value.trim();
  const tariff = ddValue('ktariff');
  if (!key) return toast('Вставьте ключ Напарника', true);
  const body = { name, key, tariff_label: tariff, owner_ids: readKeyOwners('kowners') };
  try {
    await api('/api/keys', { method: 'POST', body });
    toast('Ключ добавлен');
    go('keys');
  } catch (e) { toast(e.message, true); }
}

async function refreshKey(id) {
  try {
    await api('/api/keys/' + id + '/refresh', { method: 'POST' });
    toast('Бюджет обновлён');
    go(state.view === 'key' ? 'key' : 'keys');
  } catch (e) { toast(e.message, true); }
}

async function toggleKey(id, disabled) {
  try {
    await api('/api/keys/' + id, { method: 'PATCH', body: { disabled } });
    go('keys');
  } catch (e) { toast(e.message, true); }
}

async function deleteKey(id) {
  const ok = await confirmDialog({
    title: 'Удалить ключ?',
    text: 'Ключ удалится вместе с его токенами, сессиями и историей квоты. Отключить без удаления можно через диалог ключа.',
    ok: 'Удалить',
    danger: true,
  });
  if (!ok) return;
  try {
    await api('/api/keys/' + id, { method: 'DELETE' });
    toast('Ключ удалён');
    go('keys');
  } catch (e) { toast(e.message, true); }
}

// ---------- редактирование ключа ----------

async function openKeyEdit(id) {
  const k = (state.keys || []).find((x) => x.id === id);
  if (!k || document.getElementById('key-modal')) return;
  const wrap = document.createElement('div');
  wrap.className = 'modal-backdrop';
  wrap.id = 'key-modal';
  const tokenCount = (state.tokens || []).filter((t) => t.key_id === id).length;
  wrap.innerHTML = consoleDialog('Изменить ключ', `
      <div class="dialog-form-grid">
        <label>Название<input id="e_name" value="${esc(k.name)}"></label>
        <label>Тариф${ddHTML('e_tariff', tariffOpts(k.tariff_label), k.tariff_label || '')}</label>
        ${keyOwnersField('e_owners', k.owner_ids)}
      </div>
      <section class="dialog-section">
        <div class="row dialog-section-heading"><h3>Доступ</h3>
          <label class="switch" title="Отключение ключа остановит запросы его токенов">
            <input type="checkbox" id="e_enabled" aria-label="Ключ включён" onchange="syncDialogSwitch(this)" ${k.disabled ? '' : 'checked'}>
            <span class="track"><span class="knob"></span></span>
            <span class="switch-label">${k.disabled ? 'Выключен' : 'Включён'}</span>
          </label>
        </div>
        ${keyUsageNote()}
        <label for="e_key">Ключ Напарника</label>
        <div class="dialog-field-actions">
          <input id="e_key" class="mono" value="${esc(k.key_hint)}" autocomplete="off" spellcheck="false" readonly>
          <button type="button" class="btn ghost" data-key-copy onclick="copyKeyField()" disabled>Копировать</button>
        </div>
      </section>
      ${state.role === 'admin' ? `<details class="dialog-section server-tools-section">
        <summary>Серверные инструменты</summary>
        <div data-key-server-tools><p class="muted small">Загрузка…</p></div>
      </details>` : ''}
      <p class="dialog-meta muted small">Статус: ${esc(keyStatusText(k))} · токенов ${tokenCount} · создан ${fmtTime(k.created_at)}</p>
      <p class="field-error" data-dialog-error role="alert" hidden></p>`,
    `<button type="button" class="btn primary" data-dialog-save onclick="saveKeyEdit(${k.id})">Сохранить</button>`,
    { subtitle: k.name });
  mountDialog(wrap, closeKeyEdit, '#e_name');
  if (state.role === 'admin') loadKeyServerTools(wrap, k);
  try {
    const { key } = await api('/api/keys/' + id + '/reveal', { method: 'POST' });
    if (wrap.isConnected && key) {
      wrap.dataset.secret = key;
      const field = wrap.querySelector('#e_key');
      field.value = key;
      field.readOnly = false;
      wrap.querySelector('[data-key-copy]').disabled = false;
    }
  } catch (e) {
    if (wrap.isConnected) showDialogError(wrap, 'Не удалось расшифровать ключ: ' + e.message);
  }
}

function closeKeyEdit() {
  removeDialog(document.getElementById('key-modal'));
}

function copyKeyField() {
  const input = document.getElementById('e_key');
  if (!input || input.readOnly) return;
  copy(input.value);
}

async function saveKeyEdit(id) {
  const wrap = document.getElementById('key-modal');
  if (!wrap) return;
  const save = wrap.querySelector('[data-dialog-save]');
  if (save.disabled) return;
  const name = document.getElementById('e_name').value.trim();
  const tariff = ddValue('e_tariff');
  const field = wrap.querySelector('#e_key');
  const keyVal = field.value.trim();
  const body = { name, tariff_label: tariff, owner_ids: readKeyOwners('e_owners') };
  const rules = wrap.querySelector('[data-server-tool-rules]');
  if (rules) body.server_tool_rules = readServerToolRules(rules);
  if (!field.readOnly && keyVal && keyVal !== wrap.dataset.secret) body.key = keyVal;
  const chk = document.getElementById('e_enabled');
  if (chk) body.disabled = !chk.checked;
  save.disabled = true;
  showDialogError(wrap, '');
  try {
    await api('/api/keys/' + id, { method: 'PATCH', body });
    removeDialog(wrap);
    toast(body.key ? 'Ключ заменён' : 'Сохранено');
    if (state.view === 'keys' && !document.getElementById('key-modal')) go('keys');
  } catch (e) {
    if (wrap.isConnected) showDialogError(wrap, e.message);
    else toast(e.message, true);
  } finally {
    save.disabled = false;
  }
}

/* ---------- статистика ключа ---------- */

async function openKey(id) {
  if (state.keyID !== id) state.usageTokenId = '';
  state.keyID = id;
  await go('key');
}

const KEY_RANGES = {
  '24h': { label: 'Сутки', bucketHours: 1 },
  '7d': { label: 'Неделя', bucketHours: 6 },
  '30d': { label: 'Месяц', bucketHours: 24 },
};

async function renderKeyUsage(main, revision) {
  const tokenId = state.usageTokenId;
  const params = new URLSearchParams({ range: state.usageRange });
  if (tokenId) params.set('token_id', tokenId);
  const u = await api('/api/keys/' + state.keyID + '/usage?' + params);
  if (revision !== state.viewRevision) return;
  const c = u.current;
  const e = u.estimate || {};
  const usage = u.usage;
  const total = usage.prompt_tokens + usage.completion_tokens;
  const cachedPct = usage.prompt_tokens > 0 ? fmtPct(usage.cached_tokens / usage.prompt_tokens * 100) : '—';
  const countTokens = (t) => t.prompt_tokens + t.completion_tokens;
  const tokens = [...(u.by_token || [])].sort((a, b) => countTokens(b) - countTokens(a));
  const chartUsage = tokenId ? tokens.find((t) => String(t.token_id) === tokenId) : usage;
  const chartTotals = (u.series || []).reduce((total, point) => {
    total.input += point.input_tokens || 0;
    total.cached += point.cached_tokens || 0;
    total.output += point.output_tokens || 0;
    return total;
  }, { input: 0, cached: 0, output: 0 });
  const from = Date.parse(u.period_start);
  const until = Date.parse(u.period_end);
  const { bucketHours } = KEY_RANGES[state.usageRange];
  const level = u.key.disabled ? '' : u.key.status === 'active' ? 'ok' : 'warn';

  main.innerHTML = `
    <header class="row page-heading key-usage-heading">
      ${iconBtn('back', 'Вернуться к списку ключей', "go('keys')")}
      <h1>${esc(u.key.name)}</h1>
      <span class="badge ${level}">${esc(u.key.disabled ? 'Отключён' : statusLabel(u.key.status))}</span>
      <span class="spacer"></span>
      <div class="tabs console-range" role="group" aria-label="Период статистики">
      ${Object.entries(KEY_RANGES).map(([r, range]) =>
        `<button type="button" aria-pressed="${state.usageRange === r}" class="${state.usageRange === r ? 'active' : ''}" onclick="setRange('${r}')">${range.label}</button>`).join('')}
      </div>
    </header>

    <div class="console-summary key-metrics">
      <div><span>Запросы</span><strong>${fmtNum(usage.requests)}</strong>
        <small>${usage.requests ? 'Успешных ' + fmtPct(usage.success_pct) : '—'}</small></div>
      <div><span>Всего токенов</span><strong>${fmtNum(total)}</strong></div>
      <div><span>Средняя задержка</span><strong>${usage.requests ? fmtLogLatency(usage.avg_latency_ms) : '—'}</strong></div>
      <div><span>Из кэша</span><strong>${cachedPct}</strong><small>${fmtNum(usage.cached_tokens)} входных токенов из кэша</small></div>
    </div>

    <div class="key-usage-grid">
      <section class="card console-panel key-activity">
        <div class="row card-head"><h2>Расход токенов</h2><span class="spacer"></span><span class="muted small">Шаг ${bucketHours} ч</span></div>
        <label class="inline-label key-chart-filter">Токен
          <select id="key-chart-token" onchange="setUsageToken(this.value)">
            <option value="">Все токены ключа</option>
            ${tokens.map((t) => `<option value="${t.token_id}" ${String(t.token_id) === tokenId ? 'selected' : ''}>${esc(t.token_name || '#' + t.token_id)}</option>`).join('')}
            ${tokenId && !chartUsage ? `<option value="${esc(tokenId)}" selected>#${esc(tokenId)}</option>` : ''}
          </select>
        </label>
        ${keyUsageChart(u, bucketHours, tokenId)}
        <div class="key-usage-breakdown">
          <div><span class="muted small">Весь вход</span><strong>${fmtNum(chartTotals.input)}</strong></div>
          <div><span class="muted small key-chart-label" data-part="cached">Вход из кэша</span><strong>${fmtNum(chartTotals.cached)}</strong></div>
          <div><span class="muted small key-chart-label" data-part="uncached">Вход без кэша</span><strong>${fmtNum(chartTotals.input - chartTotals.cached)}</strong></div>
          <div><span class="muted small key-chart-label" data-part="output">Выход</span><strong>${fmtNum(chartTotals.output)}</strong></div>
        </div>
      </section>
      <section class="card console-panel key-budget">
        <div class="row card-head"><h2>Лимиты ключа</h2><span class="spacer"></span>
          ${c?.measured_at ? `<span class="muted small">Замер ${fmtTime(c.measured_at)}</span>` : ''}</div>
        ${c ? keyBudgetWindow('За 5 часов', c.used_5h, c.remaining_5h, c.resets_5h) +
          keyBudgetWindow('За неделю', c.used_week, c.remaining_week, c.resets_week) : '<p class="muted small">Замеров бюджета пока нет.</p>'}
        ${c ? `<details class="key-budget-estimate"><summary>Оценка остатка</summary>
          ${e.percent_per_request ? `<p>Около <strong>${fmtNum(e.requests_left)}</strong> запросов до исчерпания недельного лимита.</p>
            ${e.exhaust_at ? `<p>При текущем темпе лимит закончится около ${fmtTime(e.exhaust_at)}.</p>` : ''}`
            : '<p>Для прогноза нужны два замера бюджета и хотя бы один запрос.</p>'}
          ${e.note ? `<p>${esc(e.note)}</p>` : ''}</details>` : ''}
      </section>
    </div>

    <section class="card console-panel key-token-panel">
      <div class="row card-head"><h2>Расход по токенам</h2></div>
      <div class="console-table-scroll console-entity-table key-token-table">
      <table aria-label="Расход по токенам">
        <thead><tr><th>Токен</th><th>Провайдер</th><th>Запросы</th><th>Токены</th><th>Доля расхода</th><th>Последний запрос</th></tr></thead>
        <tbody>
          ${tokens.map((t) => `<tr>
            <td><button type="button" class="console-link" onclick="openActivityInterval(${from}, ${until}, ${t.token_id}, ${u.key.id})">${esc(t.token_name || '#' + t.token_id)}</button></td>
            <td class="muted small">${esc(providerLabel(t.provider))}</td>
            <td data-label="Запросы">${fmtNum(t.requests)}</td>
            <td data-label="Токены">${fmtNum(countTokens(t))}</td>
            <td data-label="Доля расхода">${total ? fmtPct(countTokens(t) / total * 100) : '—'}</td>
            <td class="small muted" data-label="Последний запрос">${fmtTime(t.last_used_at)}</td>
          </tr>`).join('') || '<tr><td colspan="6" class="muted">Нет данных за период</td></tr>'}
        </tbody>
      </table></div>
    </section>`;
}

function setRange(r) {
  state.usageRange = r;
  go('key');
}

async function setUsageToken(tokenId) {
  state.usageTokenId = tokenId;
  await go('key');
  if (state.view === 'key' && state.usageTokenId === tokenId) {
    document.getElementById('key-chart-token')?.focus();
  }
}

function keyBudgetWindow(label, used, remaining, reset) {
  const resetLabel = reset
    ? `Сброс ${fmtTime(reset)}${new Date(reset).getTime() > Date.now() ? ' · через ' + until(reset) : ''}`
    : 'Время сброса не указано';
  return `<div class="key-budget-window">
    <div class="row"><h3>${label}</h3><span class="spacer"></span><strong>${fmtPct(used)}</strong></div>
    ${bar(used)}
    <div class="row muted small"><span>Осталось ${fmtPct(remaining)}</span><span class="spacer"></span><span>${resetLabel}</span></div>
  </div>`;
}

function keyUsageChart(u, bucketHours, tokenId) {
  const hour = 3600000;
  const since = Date.parse(u.period_start);
  const start = Math.floor(since / hour) * hour;
  const end = Date.parse(u.period_end);
  const step = bucketHours * hour;
  const size = Math.ceil((end - start) / step);
  if (!u.series?.some((point) => point.tokens > 0) || !Number.isInteger(size) || size < 1 || size > 32) {
    return '<p class="muted small key-chart-empty">За выбранный период расхода токенов нет.</p>';
  }
  const bins = Array.from({ length: size }, () => ({ cached: 0, uncached: 0, output: 0 }));
  for (const point of u.series) {
    const index = Math.floor((new Date(point.ts).getTime() - start) / step);
    if (index >= 0 && index < size) {
      const cached = point.cached_tokens || 0;
      bins[index].cached += cached;
      bins[index].uncached += (point.input_tokens || 0) - cached;
      bins[index].output += point.output_tokens || 0;
    }
  }
  const total = (bin) => bin.cached + bin.uncached + bin.output;
  const peak = Math.max(1, ...bins.map(total));
  const compact = new Intl.NumberFormat('ru-RU', { notation: 'compact', maximumFractionDigits: 1 });
  const axisLabel = new Intl.DateTimeFormat('ru-RU', bucketHours === 1 ? { hour: '2-digit', minute: '2-digit' } : { day: '2-digit', month: '2-digit' });
  const marks = [0, 1, 2, 3].map((i) => axisLabel.format(start + (end - start) * i / 3));
  return `<div class="key-chart" role="group" aria-label="Расход токенов по интервалам. Пиковое значение ${fmtNum(peak)}">
    <div class="key-chart-scale muted small"><span>${compact.format(peak)}</span><span>${compact.format(peak / 2)}</span><span>0</span></div>
    <div class="key-chart-plot" style="--key-chart-bins:${size}">
      ${bins.map((bin, i) => {
        const value = total(bin);
        if (!value) return '<span aria-hidden="true"></span>';
        const from = Math.max(since, start + i * step);
        const until = Math.min(end, start + (i + 1) * step);
        const label = `${fmtTime(from)} – ${fmtTime(until)} · вход ${fmtNum(bin.cached + bin.uncached)} (из кэша ${fmtNum(bin.cached)}, без кэша ${fmtNum(bin.uncached)}), выход ${fmtNum(bin.output)}`;
        return `<button type="button" title="${esc(label)}" aria-label="${esc('Открыть журнал: ' + label)}"
          onclick="openActivityInterval(${from}, ${until}, ${Number(tokenId)}, ${u.key.id})">
          <span class="key-chart-stack" aria-hidden="true" style="--key-chart-height:${value / peak * 100}%">
            ${Object.entries(bin).filter(([, n]) => n > 0).map(([part, n]) => `<i data-part="${part}" style="flex-grow:${n}"></i>`).join('')}
          </span></button>`;
      }).join('')}
    </div>
    <div class="key-chart-axis muted small">${marks.map((text) => `<span>${text}</span>`).join('')}</div>
  </div>`;
}

/* ---------- токены ---------- */

async function renderTokens(main, revision) {
  const [tokens, keys] = await Promise.all([api('/api/tokens'), api('/api/keys')]);
  if (revision !== state.viewRevision) return;
  state.tokens = tokens;
  state.keys = keys;
  const keyName = (id) => (keys.find((k) => k.id === id) || {}).name || '—';
  const keyHint = (id) => (keys.find((k) => k.id === id) || {}).key_hint || '';

  main.innerHTML = `
    <header class="row page-heading"><h1>Токены для IDE</h1>
      ${keys.length ? '<button type="button" class="btn primary" onclick="openConsoleForm(\'console-add-token\')">Выпустить токен</button>'
        : '<button type="button" class="btn primary" onclick="go(\'keys\')">Добавить ключ</button>'}
    </header>
    ${keys.length ? `<section class="card console-panel console-entry" id="console-add-token" ${tokens.length ? 'hidden' : ''}>
      <div class="row card-head"><h2>Новый токен</h2></div>
      <div class="console-form-grid">
        <label>Название<input id="tname" placeholder="Например, «Cline, ноутбук»"></label>
        <label>Ключ${ddHTML('tkey', keys.map((k) => ({ value: String(k.id), label: k.name + ' · ' + k.key_hint })), String(keys[0].id))}</label>
        <label>Провайдер${ddHTML('tprovider', PROVIDERS, '')}</label>
        <label>Поток${ddHTML('tmode', [
          { value: '', label: 'поток: как в настройках' },
          { value: 'final', label: 'final — цельным куском' },
          { value: 'deltas', label: 'deltas — по мере готовности' },
        ], '')}</label>
        <button type="button" class="btn primary" onclick="addToken()">Создать</button>
      </div>
    </section>` : '<p class="muted">Чтобы выпустить токен, добавьте ключ Напарника.</p>'}
    <div class="card console-panel console-table-scroll console-entity-table">
      <table>
        <thead><tr><th>Название</th><th>Статус</th><th>Ключ</th><th>Провайдер</th><th>Поток</th><th>Последний запрос</th><th>Действия</th></tr></thead>
        <tbody>
          ${tokens.map((t) => {
            const dot = t.revoked_at
              ? ['crit', 'отозван']
              : (t.enabled ? ['ok', 'активен'] : ['warn', 'выключен']);
            return `<tr>
            <td>${esc(t.name)}</td>
            <td><span class="badge ${dot[0]}">${dot[1]}</span></td>
            <td class="small muted" data-label="Ключ">${esc(keyName(t.key_id))}
              ${keyHint(t.key_id) ? `<span class="mono entity-key-hint">${esc(keyHint(t.key_id))}</span>` : ''}</td>
            <td class="small muted" data-label="Провайдер">${esc(providerLabel(t.provider))}</td>
            <td data-label="Поток">${streamIcon(t.stream_mode)}</td>
            <td class="small muted" data-label="Последний запрос">${fmtTime(t.last_used_at)}</td>
            <td class="actions">
              ${t.secret_available ? iconBtn('copy', 'Скопировать токен', `copyToken(${t.id})`) : ''}
              ${iconBtn('edit', 'Изменить токен: название, ключ, провайдер, поток', `openTokenEdit(${t.id})`)}
              ${iconBtn(t.enabled ? 'powerOff' : 'powerOn', t.enabled ? 'Выключить' : 'Включить', `toggleToken(${t.id}, ${!t.enabled})`)}
              ${iconBtn('revoke', 'Отозвать — IDE перестанет подключаться', `revokeToken(${t.id})`, 'danger')}
            </td>
          </tr>`;
          }).join('') || '<tr><td colspan="7" class="muted">Пока нет токенов</td></tr>'}
        </tbody>
      </table>
    </div>`;
}

async function addToken() {
  const keyID = Number(ddValue('tkey'));
  const name = document.getElementById('tname').value.trim();
  const provider = ddValue('tprovider');
  const stream_mode = ddValue('tmode');
  if (!keyID) return toast('Сначала добавьте ключ Напарника', true);
  try {
    const res = await api('/api/tokens', { method: 'POST', body: { key_id: keyID, name, provider, stream_mode } });
    showTokenModal(res);
  } catch (e) { toast(e.message, true); }
}

function showTokenModal(res) {
  const backdrop = document.createElement('div');
  backdrop.className = 'modal-backdrop';
  backdrop.innerHTML = consoleDialog('Токен создан',
    `<p class="muted small">Скопируйте значение для настройки IDE.</p><pre id="tokval">${esc(res.token)}</pre>`,
    `<button type="button" class="btn ghost" data-dialog-close>Готово</button>
     <button type="button" class="btn primary" data-copy-token>Копировать токен</button>`);
  backdrop.querySelector('[data-copy-token]').addEventListener('click', () => copy(res.token));
  mountDialog(backdrop, () => {
    removeDialog(backdrop);
    if (state.view === 'tokens') go('tokens');
  }, '[data-copy-token]');
}

async function toggleToken(id, enabled) {
  try {
    await api('/api/tokens/' + id, { method: 'PATCH', body: { enabled } });
    go('tokens');
  } catch (e) { toast(e.message, true); }
}

async function revokeToken(id) {
  const ok = await confirmDialog({
    title: 'Отозвать токен?',
    text: 'IDE перестанет подключаться с этим токеном. Для восстановления доступа выпустите новый токен или перевыпустите этот в редакторе.',
    ok: 'Отозвать',
    danger: true,
  });
  if (!ok) return;
  try {
    await api('/api/tokens/' + id + '/revoke', { method: 'POST' });
    go('tokens');
  } catch (e) { toast(e.message, true); }
}

async function copyToken(id) {
  try {
    const res = await api('/api/tokens/' + id + '/reveal', { method: 'POST' });
    await copy(res.token);
  } catch (e) { toast(e.message, true); }
}

// ---------- редактирование токена ----------

function openTokenEdit(id) {
  const t = (state.tokens || []).find((x) => x.id === id);
  if (!t || document.getElementById('token-modal')) return;
  const keys = state.keys || [];
  const status = t.revoked_at
    ? 'отозван ' + fmtTime(t.revoked_at)
    : (t.enabled ? 'включён' : 'выключен');
  const wrap = document.createElement('div');
  wrap.className = 'modal-backdrop';
  wrap.id = 'token-modal';
  wrap.innerHTML = consoleDialog('Изменить токен', `
      <div class="dialog-form-grid">
        <label>Название<input id="te_name" value="${esc(t.name)}"></label>
        <label>Ключ Напарника${ddHTML('te_key',
          keys.length ? keys.map((k) => ({ value: String(k.id), label: k.name + ' · ' + k.key_hint })) : [{ value: String(t.key_id), label: 'Ключ №' + t.key_id }],
          String(t.key_id))}</label>
        <label>Провайдер${ddHTML('te_provider', PROVIDERS, t.provider || '')}</label>
        <label>Поток${ddHTML('te_stream', [
          { value: '', label: 'как в настройках' },
          { value: 'final', label: 'final — цельным куском' },
          { value: 'deltas', label: 'deltas — по мере готовности' },
        ], t.stream_mode || '')}</label>
      </div>
      <section class="dialog-section">
        <div class="row dialog-section-heading"><h3>Доступ</h3>
          <label class="switch" title="${t.revoked_at ? 'Токен отозван — включить нельзя, только перевыпустить' : 'Включить или выключить токен'}">
            <input type="checkbox" id="te_enabled" aria-label="Токен включён" onchange="syncDialogSwitch(this)"
              ${t.enabled && !t.revoked_at ? 'checked' : ''} ${t.revoked_at ? 'disabled' : ''}>
            <span class="track"><span class="knob"></span></span>
            <span class="switch-label">${t.revoked_at ? 'Отозван' : t.enabled ? 'Включён' : 'Выключен'}</span>
          </label>
        </div>
        <label for="te_token">Токен</label>
        <div class="dialog-field-actions">
          <input id="te_token" class="mono" readonly autocomplete="off" placeholder="${t.secret_available ? 'Значение скрыто' : 'Значение не сохранено'}">
          <button type="button" class="btn ghost" data-token-reveal onclick="revealTokenField(${t.id})" ${t.secret_available ? '' : 'disabled'}>Показать</button>
          <button type="button" class="btn ghost" data-token-copy onclick="copyTokenField()" disabled>Копировать</button>
        </div>
        <p class="dialog-meta muted small">Префикс <span class="mono" id="te_prefix">${esc(t.prefix)}…</span>
          · создан ${fmtTime(t.created_at)} · последний запрос ${fmtTime(t.last_used_at)}${t.revoked_at ? ` · <span data-token-revoked>${esc(status)}</span>` : ''}</p>
        <button type="button" class="btn ghost" data-token-rotate onclick="rotateTokenField(${t.id})">Перевыпустить токен</button>
      </section>
      <p class="field-error" data-dialog-error role="alert" hidden></p>`,
    `<button type="button" class="btn primary" data-dialog-save onclick="saveTokenEdit(${t.id})">Сохранить</button>`,
    { subtitle: t.name });
  mountDialog(wrap, closeTokenEdit, '#te_name');
}

async function revealTokenField(id) {
  const wrap = document.getElementById('token-modal');
  if (!wrap) return;
  const button = wrap.querySelector('[data-token-reveal]');
  const rotate = wrap.querySelector('[data-token-rotate]');
  if (button.disabled || rotate.disabled) return;
  button.disabled = true;
  rotate.disabled = true;
  showDialogError(wrap, '');
  try {
    const res = await api('/api/tokens/' + id + '/reveal', { method: 'POST' });
    if (wrap.isConnected) {
      wrap.querySelector('#te_token').value = res.token;
      wrap.querySelector('[data-token-copy]').disabled = !res.token;
    }
  } catch (e) {
    if (wrap.isConnected) showDialogError(wrap, e.message);
  } finally {
    button.disabled = false;
    rotate.disabled = false;
  }
}

function copyTokenField() {
  const input = document.getElementById('te_token');
  if (!input || !input.value) return toast('Сначала нажмите «Показать»', true);
  copy(input.value);
}

async function rotateTokenField(id) {
  const wrap = document.getElementById('token-modal');
  if (!wrap) return;
  const rotate = wrap.querySelector('[data-token-rotate]');
  const reveal = wrap.querySelector('[data-token-reveal]');
  const save = wrap.querySelector('[data-dialog-save]');
  if (rotate.disabled || save.disabled) return;
  const ok = await confirmDialog({
    title: 'Перевыпустить токен?',
    text: 'Старое значение сразу перестанет работать, токен снова станет активным. Ключ, провайдер и поток сохранятся.',
    ok: 'Перевыпустить',
    danger: true,
  });
  if (!ok || !wrap.isConnected || rotate.disabled || save.disabled) return;
  rotate.disabled = true;
  save.disabled = true;
  const wasDisabled = reveal.disabled;
  reveal.disabled = true;
  showDialogError(wrap, '');
  try {
    const res = await api('/api/tokens/' + id + '/rotate', { method: 'POST' });
    const token = state.tokens.find((item) => item.id === id);
    if (token) Object.assign(token, { prefix: res.prefix, enabled: true, revoked_at: null, secret_available: true });
    if (wrap.isConnected) {
      wrap.querySelector('#te_token').value = res.token;
      wrap.querySelector('#te_prefix').textContent = res.prefix + '…';
      wrap.querySelector('[data-token-revoked]')?.remove();
      const enabled = wrap.querySelector('#te_enabled');
      enabled.disabled = false;
      enabled.checked = true;
      syncDialogSwitch(enabled);
      wrap.querySelector('[data-token-copy]').disabled = false;
      reveal.disabled = false;
    }
    toast('Новый токен сгенерирован — скопируйте его');
  } catch (e) {
    reveal.disabled = wasDisabled;
    if (wrap.isConnected) showDialogError(wrap, e.message);
    else toast(e.message, true);
  } finally {
    rotate.disabled = false;
    save.disabled = false;
  }
}

function closeTokenEdit() {
  removeDialog(document.getElementById('token-modal'));
}

async function saveTokenEdit(id) {
  const wrap = document.getElementById('token-modal');
  if (!wrap) return;
  const save = wrap.querySelector('[data-dialog-save]');
  if (save.disabled) return;
  const name = document.getElementById('te_name').value.trim();
  if (!name) {
    showDialogError(wrap, 'Название не может быть пустым');
    wrap.querySelector('#te_name').focus();
    return;
  }
  const body = {
    key_id: Number(ddValue('te_key')),
    name,
    provider: ddValue('te_provider'),
    stream_mode: ddValue('te_stream'),
  };
  // Отозванный токен переключателем не оживить — флаг не отправляем.
  const chk = document.getElementById('te_enabled');
  if (chk && !chk.disabled) body.enabled = chk.checked;
  save.disabled = true;
  showDialogError(wrap, '');
  try {
    await api('/api/tokens/' + id, { method: 'PATCH', body });
    removeDialog(wrap);
    toast('Сохранено');
    if (state.view === 'tokens' && !document.getElementById('token-modal')) go('tokens');
  } catch (e) {
    if (wrap.isConnected) showDialogError(wrap, e.message);
    else toast(e.message, true);
  } finally {
    save.disabled = false;
  }
}

/* ---------- сессии ---------- */

async function renderSessions(main, revision) {
  const [sessions, tokens] = await Promise.all([api('/api/sessions'), api('/api/tokens')]);
  if (revision !== state.viewRevision) return;
  const tokenName = (id) => (tokens.find((t) => t.id === id) || {}).name || ('#' + id);

  main.innerHTML = `
    <header class="row page-heading">
      <h1>Сессии ${infoBtn('Контекст показывает последний замер по ветке на стороне 1С. Замеры появляются после запросов. Сброс удаляет привязку, следующий запрос создаёт новый диалог.', 'Про сессии')}</h1>
      <button type="button" id="reset-all-sessions" class="btn danger" onclick="resetAllSessions()" ${state.resettingSessions ? 'disabled' : ''}>
        ${state.resettingSessions ? 'Разрываем сессии…' : 'Разорвать все сессии'}
      </button>
    </header>
    <section class="card console-panel">
      <div class="row card-head"><span class="muted small">${sessions.length === 200 ? 'Последние 200 сессий' : 'Сессий: ' + fmtNum(sessions.length)}</span>
        <span class="spacer"></span>${iconBtn('refresh', 'Обновить сессии', "go('sessions')")}</div>
      <div class="console-table-scroll console-entity-table console-session-table">
      <table aria-label="Список сессий">
        <thead><tr><th>Токен</th><th>Протокол</th><th>Сессия</th><th>Диалог</th><th>Контекст</th><th>Обновлена</th><th>Действие</th></tr></thead>
        <tbody>
          ${sessions.map((s, index) => `<tr>
            <td>${esc(tokenName(s.token_id))}</td>
            <td><span class="badge">${esc(LOG_PROTOCOLS[s.protocol] || s.protocol || '—')}</span></td>
            <td class="mono small" data-label="Сессия" title="${esc(s.session_id)}">${esc(cutSessionID(s.session_id, 24))}</td>
            <td data-label="Диалог">${s.conversation ? `<button type="button" class="console-link mono small"
              data-session-conversation="${index}" title="${esc(s.conversation)}" aria-label="Открыть диалог ${esc(s.conversation)}">${esc(cutSessionID(s.conversation, 8))}</button>` : '—'}</td>
            <td data-label="Контекст">${branchContextHTML(s.branch_context) || '<span class="muted">—</span>'}</td>
            <td class="small muted" data-label="Обновлена">${fmtTime(s.updated_at)}</td>
            <td class="actions">
              ${iconBtn('unlink', 'Сбросить сессию — следующий запрос начнёт новый диалог', {
                'data-reset-session': '', 'data-token-id': s.token_id,
                'data-protocol': s.protocol, 'data-session-id': s.session_id,
              })}
            </td>
          </tr>`).join('') || '<tr><td colspan="7" class="muted">Активных сессий нет</td></tr>'}
        </tbody>
      </table>
      </div>
    </section>`;
  main.querySelectorAll('[data-reset-session]').forEach((button) => {
    button.addEventListener('click', () => {
      const { tokenId, protocol, sessionId } = button.dataset;
      resetSession(tokenId, protocol, sessionId);
    });
  });
  main.querySelectorAll('[data-session-conversation]').forEach((button) => {
    const session = sessions[Number(button.dataset.sessionConversation)];
    button.addEventListener('click', () => openSessionConversation(session, tokenName(session.token_id), button));
  });
}

async function openSessionConversation(session, name, opener) {
  if (document.getElementById('session-conversation')) return;
  const wrap = document.createElement('div');
  wrap.className = 'modal-backdrop session-conversation';
  wrap.id = 'session-conversation';
  wrap.innerHTML = consoleDialog('Диалог 1С:Напарника', '<p class="muted" role="status">Загружаем историю из 1С…</p>', '', { subtitle: name });
  const controller = new AbortController();
  mountDialog(wrap, () => { controller.abort(); removeDialog(wrap); });
  wrap.returnFocus = opener;
  const body = wrap.querySelector('.console-dialog-body');
  const query = new URLSearchParams({ token_id: session.token_id, protocol: session.protocol, session_id: session.session_id });
  try {
    const data = await api('/api/sessions/conversation?' + query, { signal: controller.signal });
    if (!wrap.isConnected) return;
    if (data.title) wrap.querySelector('h2').textContent = data.title;
    const { ui_language, programming_language, script_language } = data.details;
    const languages = [ui_language, programming_language, script_language].filter(Boolean).map(esc);
    body.innerHTML = `
      <dl class="conversation-facts">
        <div><dt>ID диалога</dt><dd class="mono">${esc(data.uuid)}</dd></div>
        ${data.parent ? `<div><dt>Точка продолжения</dt><dd class="mono">${esc(data.parent)}</dd></div>` : ''}
        ${data.created_at ? `<div><dt>Создан</dt><dd>${fmtDateTime(data.created_at)}</dd></div>` : ''}
        ${languages.length ? `<div><dt>Языки</dt><dd>${languages.join(' · ')}</dd></div>` : ''}
        ${session.branch_context ? `<div><dt>Контекст ветки</dt><dd>${branchContextHTML(session.branch_context)}</dd></div>` : ''}
      </dl>
      ${data.recovery_pending ? '<p class="small muted">После обрыва потока восстановление сессии ещё не завершено.</p>' : ''}
      ${!data.recovery_pending ? `<details class="conversation-actions">
        <summary>Управление диалогом</summary>
        <form>
          <label>Название диалога
            <input name="title" value="${esc(data.title)}" required>
          </label>
          <div class="row">
            <button type="submit" class="btn primary">Сохранить название</button>
            <button type="button" class="btn ghost" data-generate-title>Сгенерировать название</button>
            <button type="button" class="btn danger" data-delete-conversation>Удалить диалог в 1С</button>
          </div>
          <div data-conversation-result role="status" hidden></div>
          <button type="button" class="btn ghost" data-refresh-conversation hidden>Обновить карточку</button>
        </form>
      </details>` : ''}
      ${!data.recovery_pending && data.history.total ? `<details class="conversation-compact">
        <summary>Сжать контекст</summary>
        <form>
          <p class="muted small">1С выполняет сжатие для диалога. Замеры берутся по последней ветке в 1С.</p>
          <label>Инструкция для сжатия (необязательно)
            <textarea name="instruction" rows="2" maxlength="1000" placeholder="Например, сохрани принятые решения и открытые задачи"></textarea>
          </label>
          <button type="submit" class="btn primary">Запустить сжатие</button>
          <div data-compact-result role="status" hidden></div>
        </form>
      </details>` : ''}
      ${data.branch.total ? `<div class="tabs" role="group" aria-label="История диалога">
        <button type="button" class="active" data-conversation-view="branch" aria-pressed="true">Текущая ветка</button>
        <button type="button" data-conversation-view="history" aria-pressed="false">Вся история</button>
      </div>` : (data.parent ? '<p class="muted small">Точка продолжения отсутствует в истории 1С.</p>' : '')}
      <section class="conversation-history" aria-label="Сообщения диалога"></section>`;
    const compactForm = body.querySelector('.conversation-compact form');
    compactForm?.addEventListener('submit', (event) => {
      event.preventDefault();
      compactSessionConversation(compactForm, session, data.uuid);
    });
    const actions = body.querySelector('.conversation-actions form');
    if (actions) bindConversationActions(actions, wrap, session, data, name, opener);
    const history = body.querySelector('.conversation-history');
    const tabs = [...body.querySelectorAll('[data-conversation-view]')];
    const show = (view) => {
      for (const tab of tabs) {
        const current = tab.dataset.conversationView === view;
        tab.classList.toggle('active', current);
        tab.setAttribute('aria-pressed', String(current));
      }
      history.innerHTML = conversationHistoryHTML(data[view], data.parent, view === 'history' && data.branch.total > 0);
    };
    for (const tab of tabs) tab.addEventListener('click', () => show(tab.dataset.conversationView));
    show(data.branch.total ? 'branch' : 'history');
  } catch (error) {
    if (wrap.isConnected) {
      body.innerHTML = '<p class="error" role="alert"></p>';
      body.firstElementChild.textContent = error.message;
    }
  }
}

function conversationTitleDraft(data) {
  // The upstream history also stores IDE instructions and replayed tool results as user messages.
  const injectedContext = /^(?:\[Системные инструкции\]|Результат инструмента\s|<(?:system-reminder|important_rules|environment_context)(?:\s|>))/i;
  const connectivityCheck = /^(?:ping|pong|пинг|понг|test|тест|проверка связи|проверка подключения|hello|hi|привет|здравствуйте|ok|ок)[.!?…]*$/i;
  for (const view of [data.branch, data.history]) {
    for (const message of view.messages) {
      if (message.role !== 'user' || !message.text) continue;
      const text = message.text.replace(/\s+/g, ' ').trim();
      if (!text || injectedContext.test(text) || connectivityCheck.test(text)) continue;
      const chars = Array.from(text);
      return chars.length <= 72 ? text : chars.slice(0, 71).join('').trimEnd() + '…';
    }
  }
  return '';
}

function bindConversationActions(form, wrap, session, data, name, opener) {
  const base = '/api/sessions/conversation';
  const ref = { token_id: session.token_id, protocol: session.protocol, session_id: session.session_id, conversation: data.uuid };
  const heading = wrap.querySelector('h2');
  const field = form.elements.title;
  const output = form.querySelector('[data-conversation-result]');
  const refresh = form.querySelector('[data-refresh-conversation]');
  const controls = Array.from(form.elements);
  let working = false;
  async function perform(method, path, body, pending) {
    if (working || !form.isConnected) return;
    working = true;
    controls.forEach((control) => { control.disabled = true; });
    refresh.hidden = true;
    output.hidden = false;
    output.classList.remove('error');
    output.textContent = pending;
    const finishDelete = (message) => {
      if (wrap.isConnected) wrap.closeDialog();
      toast(message);
      if (state.view === 'sessions') go('sessions');
    };
    try {
      const result = await api(path, { method, body });
      if (method === 'DELETE') {
        finishDelete('Диалог удалён в 1С');
      } else if (form.isConnected) {
        data.title = field.value = result.title;
        heading.textContent = result.title || 'Диалог 1С:Напарника';
        output.textContent = 'Название обновлено';
      }
    } catch (error) {
      if (method === 'DELETE' && error.status === 404) {
        finishDelete(error.message);
      } else if (form.isConnected) {
        if (method === 'POST' && error.status === 424 && !field.value.trim()) {
          const draft = conversationTitleDraft(data);
          if (draft) {
            field.value = draft;
            output.textContent = '1С не предложила название. В поле подставлен черновик из сообщения. Проверьте его и нажмите «Сохранить название».';
            return;
          }
          output.classList.add('error');
          output.textContent = '1С не предложила название, а в истории нет подходящего сообщения для черновика. Введите название вручную или задайте вопрос в IDE.';
          return;
        }
        output.classList.add('error');
        output.textContent = error.message;
        refresh.hidden = error.status !== 409 && error.status !== 404;
      }
    } finally {
      working = false;
      controls.forEach((control) => { control.disabled = false; });
    }
  }
  form.addEventListener('submit', (event) => {
    event.preventDefault();
    perform('PUT', base + '/title', { ...ref, title: field.value.trim() }, 'Сохраняем название…');
  });
  form.querySelector('[data-generate-title]').addEventListener('click', () => {
    perform('POST', base + '/title', ref, 'Получаем название от 1С…');
  });
  form.querySelector('[data-delete-conversation]').addEventListener('click', async () => {
    if (working) return;
    const confirmed = await confirmDialog({
      title: 'Удалить диалог в 1С?',
      text: `«${data.title || data.uuid}». История и ветки этого диалога будут удалены в 1С. Следующий запрос откроет новый диалог.`,
      ok: 'Удалить диалог в 1С',
      danger: true,
    });
    if (confirmed) perform('DELETE', base, ref, 'Удаляем диалог в 1С…');
  });
  refresh.addEventListener('click', () => {
    wrap.closeDialog();
    openSessionConversation(session, name, opener);
  });
}

async function compactSessionConversation(form, session, conversation) {
  const button = form.querySelector('button[type="submit"]');
  const field = form.elements.instruction;
  const output = form.querySelector('[data-compact-result]');
  if (button.disabled) return;
  button.disabled = field.disabled = true;
  output.hidden = false;
  output.classList.remove('error');
  output.textContent = 'Ожидаем сжатия в 1С…';
  try {
    const result = await api('/api/sessions/conversation/compact', {
      method: 'POST', body: { token_id: session.token_id, protocol: session.protocol,
        session_id: session.session_id, conversation, instruction: field.value.trim() },
    });
    if (output.isConnected) {
      const label = result.status === 'compact_limited' ? '1С ограничила сжатие' : 'Сжатие завершено';
      const measurement = (value) => value ? `${fmtNum(value.token_count)} / ${fmtNum(value.max_context_length)} токенов` : 'Замер недоступен';
      const difference = result.before && result.after ? result.before.token_count - result.after.token_count : null;
      output.innerHTML = `<strong>${label}</strong><dl class="conversation-facts">
        <div><dt>До сжатия</dt><dd>${measurement(result.before)}</dd></div>
        <div><dt>После сжатия</dt><dd>${measurement(result.after)}</dd></div>
        </dl>${difference === 0 ? '<p class="muted small">Число токенов осталось прежним.</p>'
          : difference > 0 ? `<p class="muted small">Сокращено на ${fmtNum(difference)} токенов.</p>` : ''}`;
    }
  } catch (error) {
    if (output.isConnected) {
      output.classList.add('error');
      output.textContent = error.message;
    }
  } finally {
    button.disabled = field.disabled = false;
  }
}

function conversationHistoryHTML(view, parent, markOtherBranches) {
  if (!view.messages.length) return '<p class="muted">Сообщений пока нет.</p>';
  const roles = { user: 'Пользователь', assistant: 'Напарник', tool: 'Инструмент' };
  return `${view.total > view.messages.length ? `<p class="muted small">Последние ${fmtNum(view.messages.length)} из ${fmtNum(view.total)} сообщений.</p>` : ''}
    <ol class="conversation-messages">${view.messages.map((msg) => `<li>
      <div class="row conversation-message-head">
        <strong>${roles[msg.role] || 'Сообщение'}</strong>
        ${msg.uuid === parent ? '<span class="badge ok">Точка продолжения</span>' : ''}
        ${msg.branch_point ? '<span class="badge">Развилка</span>' : ''}
        ${markOtherBranches && !msg.on_branch ? '<span class="badge">Другая ветка</span>' : ''}
        ${msg.created_at ? `<time class="muted small" datetime="${esc(msg.created_at)}">${fmtDateTime(msg.created_at)}</time>` : ''}
      </div>
      <div class="muted small conversation-message-ids">
        <span title="${esc(msg.uuid)}">ID <code>${esc(cutSessionID(msg.uuid, 12))}</code></span>
        ${msg.parent_uuid ? `<span title="${esc(msg.parent_uuid)}">Родитель <code>${esc(cutSessionID(msg.parent_uuid, 12))}</code></span>` : ''}
      </div>
      ${msg.text ? `<pre class="conversation-text">${esc(msg.text)}</pre>` : ''}
      ${msg.truncated ? '<p class="muted small">Показаны первые 4 000 символов.</p>' : ''}
      ${msg.tools?.length ? `<p class="small">Вызовы <span class="muted">${msg.tools.map((tool) => esc(serverToolLabel(tool))).join(', ')}</span></p>` : ''}
      ${msg.tool_call_id || msg.tool_status ? `<p class="small muted">${[msg.tool_status, msg.tool_call_id].filter(Boolean).map(esc).join(' · ')}</p>` : ''}
    </li>`).join('')}</ol>`;
}

function branchContextHTML(ctx) {
  if (!ctx || ctx.max_context_length <= 0) return '';
  const percent = ctx.token_count / ctx.max_context_length * 100;
  return `<div class="branch-context" title="${esc(`Ветка ${ctx.branch} · ${fmtDateTime(ctx.measured_at)}`)}">
    <span><strong>${fmtPct(percent)}</strong> <small>${fmtNum(ctx.token_count)} / ${fmtNum(ctx.max_context_length)}</small></span>
    <progress aria-label="Заполнение контекста" max="100" value="${Math.min(100, percent)}"></progress>
    ${ctx.before_compact ? '<small class="muted">До запроса на сжатие</small>' : ''}
  </div>`;
}

function cutSessionID(value, size) {
  const id = String(value || '');
  if (!id) return '—';
  return id.length > size ? id.slice(0, size) + '…' : id;
}

async function resetSession(tokenID, protocol, sessionID) {
  try {
    await api('/api/sessions?token_id=' + tokenID + '&protocol=' + encodeURIComponent(protocol) +
      '&session_id=' + encodeURIComponent(sessionID), { method: 'DELETE' });
    toast('Сессия сброшена');
    if (state.view === 'sessions') go('sessions');
  } catch (e) { toast(e.message, true); }
}

async function resetAllSessions() {
  if (state.resettingSessions) return;
  const confirmed = await confirmDialog({
    title: 'Разорвать все сессии?',
    text: 'Текущие запросы завершатся. После сброса следующий запрос каждой сессии создаст новый диалог. Ключи, токены и журнал сохранятся.',
    ok: 'Разорвать все сессии',
    danger: true,
  });
  if (!confirmed || state.resettingSessions) return;
  state.resettingSessions = true;
  const button = document.getElementById('reset-all-sessions');
  if (button) {
    button.disabled = true;
    button.textContent = 'Разрываем сессии…';
  }
  try {
    const result = await api('/api/sessions/all', { method: 'DELETE' });
    toast('Сброшено сессий: ' + fmtNum(result.deleted));
  } catch (e) {
    toast(e.message, true);
  } finally {
    state.resettingSessions = false;
    if (state.view === 'sessions') go('sessions');
  }
}

/* ---------- журнал ---------- */

const LOG_PAGE_SIZE = 50;
const LOG_PROTOCOLS = {
  openai: 'OpenAI Chat', responses: 'OpenAI Responses', anthropic: 'Anthropic', gemini: 'Gemini',
};

function fmtLogLatency(ms) {
  if (ms == null || ms < 0) return '—';
  if (ms < 1000) return fmtNum(ms) + ' мс';
  return new Intl.NumberFormat('ru-RU', { maximumFractionDigits: 2 }).format(ms / 1000) + ' с';
}

function logErrorLabel(e) {
  if (e.status < 400) return 'Выполнен';
  const labels = {
    budget_exceeded: 'Исчерпан лимит', rate_limit_exceeded: 'Слишком много запросов',
    no_active_tariff: 'Нет активного тарифа', timeout: 'Таймаут ответа',
    invalid_token: 'Недействительный токен', protocol_not_allowed: 'Протокол не разрешён',
    no_token: 'Не задан токен', recovery_pending: 'Ответ ещё восстанавливается',
    upstream_error: 'Ошибка Напарника', upstream_connection: 'Не удалось подключиться к Напарнику',
    bad_stream: 'Сбой потока SSE', invalid_request_error: 'Некорректный запрос',
  };
  const codes = { 401: 'Ошибка авторизации', 403: 'Доступ запрещён', 429: 'Лимит запросов', 502: 'Ошибка шлюза', 504: 'Таймаут ответа' };
  return Object.hasOwn(labels, e.error_type) ? labels[e.error_type] : codes[e.status] || e.error_type || 'Ошибка запроса';
}

function localLogTime(date, withSeconds = false) {
  return new Date(date.getTime() - date.getTimezoneOffset() * 60000).toISOString().slice(0, withSeconds ? 19 : 16);
}

function openActivityInterval(from, until, tokenId = 0, keyId = 0, errorCause = '', traceGroup = '') {
  const start = new Date(from);
  // График использует исключительную верхнюю границу, а журнал — включительную.
  const end = new Date(new Date(until).getTime() - 1000);
  if (!Number.isFinite(start.getTime()) || !Number.isFinite(end.getTime()) || end < start) return;
  state.logFilter = {
    tokenId: tokenId ? String(tokenId) : '', keyId: keyId ? String(keyId) : '', protocol: '', statusGroup: '',
    errorCause, traceGroup, from: localLogTime(start, true), to: localLogTime(end, true),
    fromISO: start.toISOString(), toISO: end.toISOString(),
  };
  state.logOffset = 0;
  state.logSelected = null;
  go('logs');
}

function openErrorJournal(id = null) {
  state.logFilter = { tokenId: '', protocol: '', statusGroup: 'errors', from: localLogTime(new Date(Date.now() - 86400000)), to: '' };
  state.logOffset = 0;
  state.logSelected = id;
  go('logs');
}

function logFilterTime(value, upper) {
  const date = new Date(value);
  // Поле datetime-local не передаёт часовой пояс. Переводим в UTC в браузере.
  const endOfMinute = upper && /T\d{2}:\d{2}$/.test(value) ? 59000 : 0;
  return new Date(date.getTime() + endOfMinute).toISOString();
}

// logQuery собирает параметры запроса журнала: активный отбор плюс то, что
// передали явно. Один построитель на список и выгрузку — иначе фильтры в них
// разъезжаются и CSV приходит не за тот период, что видно на экране.
function logQuery(extra) {
  const p = new URLSearchParams();
  const f = state.logFilter || {};
  if (f.keyId) p.set('key_id', f.keyId);
  if (f.tokenId) p.set('token_id', f.tokenId);
  if (f.protocol) p.set('protocol', f.protocol);
  if (f.statusGroup) p.set('status_group', f.statusGroup);
  if (f.errorCause) p.set('error_cause', f.errorCause);
  if (f.traceGroup) p.set('trace_group', f.traceGroup);
  if (f.from) p.set('from', f.fromISO || logFilterTime(f.from, false));
  if (f.to) p.set('to', f.toISO || logFilterTime(f.to, true));
  if (extra) Object.entries(extra).forEach(([k, v]) => p.set(k, String(v)));
  return p.toString();
}

// applyLogFilter переносит выбранный отбор в состояние и перечитывает журнал
// с первой страницы: после сужения выборки текущая страница «уезжает» за конец.
function applyLogFilter() {
  const fromEl = document.getElementById('log-from');
  const toEl = document.getElementById('log-to');
  const from = fromEl ? fromEl.value : '';
  const to = toEl ? toEl.value : '';
  const tokenId = ddValue('log-token') || '';
  const previous = state.logFilter;
  // datetime-local может убрать нулевые секунды из value.
  const normalize = (value) => value.replace(/(T\d{2}:\d{2}):00$/, '$1');
  const fromISO = normalize(from) === normalize(previous.from) ? previous.fromISO : undefined;
  const toISO = normalize(to) === normalize(previous.to) ? previous.toISO : undefined;
  if ((from && isNaN(new Date(from))) || (to && isNaN(new Date(to)))) {
    toast('Укажите корректную дату и время', true);
    return;
  }
  if (from && to && new Date(toISO || to) < new Date(fromISO || from)) {
    toast('Дата «по» раньше даты «с»', true);
    return;
  }
  state.logFilter = {
    tokenId, keyId: previous.keyId, protocol: ddValue('log-protocol'), statusGroup: ddValue('log-status'),
    errorCause: ddValue('log-cause'), traceGroup: ddValue('log-trace'), from, to, fromISO, toISO,
  };
  state.logOffset = 0;
  state.logSelected = null;
  go('logs');
}

function resetLogFilter() {
  state.logFilter = { tokenId: '', protocol: '', statusGroup: '', from: '', to: '' };
  state.logOffset = 0;
  state.logSelected = null;
  go('logs');
}

async function renderLogs(main, revision) {
  const size = LOG_PAGE_SIZE;
  if (state.logOffset < 0) state.logOffset = 0;
  const [keys, tokens, res] = await Promise.all([
    api('/api/keys'), api('/api/tokens'), api('/api/logs?' + logQuery({ limit: size, offset: state.logOffset })),
  ]);
  if (state.view !== 'logs' || revision !== state.viewRevision) return;
  const entries = res.entries || [];
  state.logCanViewRequestText = res.can_view_request_text === true;
  state.logTotal = res.total;
  // После очистки текущая страница могла оказаться за пределами журнала.
  if (res.total > 0 && state.logOffset >= res.total) {
    state.logOffset = Math.floor((res.total - 1) / size) * size;
    return renderLogs(main, revision);
  }
  if (res.total === 0) state.logOffset = 0;

  // Записи и справочники держим в состоянии: карточка записи открывается по клику без запроса к серверу.
  state.logEntries = entries;
  state.logTokens = tokens;
  state.logKeys = keys;

  const tokenName = (id) => (tokens.find((t) => t.id === id) || {}).name || ('#' + id);
  const keyId = state.logFilter.keyId;
  const keyName = keys.find((key) => String(key.id) === keyId)?.name || '#' + keyId;
  const filterTokens = tokens.filter((t) => !keyId || String(t.key_id) === keyId || String(t.id) === state.logFilter.tokenId);
  const cut = (s, n) => {
    const t = String(s || '');
    return t.length > n ? t.slice(0, n - 1) + '…' : t;
  };
  const from = res.total ? state.logOffset + 1 : 0;
  const to = state.logOffset + entries.length;
  const prevOff = iconBtn('prev', 'Предыдущая страница', 'logsPage(-1)', '', state.logOffset <= 0);
  const nextOff = iconBtn('next', 'Следующая страница', 'logsPage(1)', '', to >= res.total);

  main.innerHTML = `
    <header class="row page-heading"><h1>Журнал запросов ${infoBtn(
      'Фильтры действуют на список и выгрузку CSV. Нажмите на запись, чтобы открыть детали запроса.',
      'Справка по журналу запросов',
    )}</h1>${keyId ? `<span class="badge">Ключ: ${esc(keyName)}</span>` : ''}</header>

    <section class="card settings-section card-compact" aria-label="Отбор и действия журнала">
      <div class="card-head log-toolbar">
        <div class="row log-filter">
          ${ddHTML('log-token', [{ value: '', label: 'Все токены' }].concat(
            filterTokens.map((t) => ({ value: String(t.id), label: t.name || ('#' + t.id) }))
          ), state.logFilter.tokenId)}
          ${ddHTML('log-protocol', [{ value: '', label: 'Все протоколы' }].concat(
            Object.entries(LOG_PROTOCOLS).map(([value, label]) => ({ value, label }))
          ), state.logFilter.protocol)}
          ${ddHTML('log-status', [
            { value: '', label: 'Все статусы' },
            { value: 'errors', label: 'Только ошибки' },
            { value: 'success', label: 'Успешные' },
          ], state.logFilter.statusGroup)}
          ${ddHTML('log-cause', [{ value: '', label: 'Все причины' }].concat(
            Object.entries(LOG_ERROR_CAUSES).map(([value, label]) => ({ value, label }))
          ), state.logFilter.errorCause || '')}
          ${state.logFilter.traceGroup ? ddHTML('log-trace', [{ value: '', label: 'Все записи' }].concat(
            Object.entries(LOG_TRACE_GROUPS).map(([value, label]) => ({ value, label }))
          ), state.logFilter.traceGroup) : ''}
          <label class="inline-label">с
            <input id="log-from" type="datetime-local" step="1" value="${esc(state.logFilter.from)}">
          </label>
          <label class="inline-label">по
            <input id="log-to" type="datetime-local" step="1" value="${esc(state.logFilter.to)}">
          </label>
          <div class="row log-filter-actions">
            ${iconBtn('clear', 'Сбросить отбор', 'resetLogFilter()')}
            ${iconBtn('check', 'Применить отбор', 'applyLogFilter()', 'primary')}
            ${iconBtn('download', 'Выгрузить CSV', 'exportLogs()')}
          </div>
        </div>
      </div>
    </section>

    <section class="card console-panel" aria-label="Записи журнала">
      <div class="card-head">
        <span class="muted small">${res.total ? `${fmtNum(from)}–${fmtNum(to)} из ${fmtNum(res.total)}` : 'Нет записей'}</span>
        <span class="spacer"></span>
        ${iconBtn('refresh', 'Обновить список', "go('logs')")}
        ${prevOff}
        ${nextOff}
      </div>
      <div class="console-table-scroll"><table>
        <thead><tr><th>Время</th><th>Токен</th><th class="log-col-prompt">Запрос</th><th class="log-col-protocol">Протокол</th><th>Статус</th><th class="log-col-tokens">Токены</th><th>Задержка</th><th></th></tr></thead>
        <tbody>
          ${entries.map((e) => `<tr class="row-click" data-log-id="${e.id}" onclick="openLogEntry(${e.id})">
            <td class="small">${fmtTime(e.ts)}</td>
            <td class="small">${esc(tokenName(e.token_id))}</td>
            <td class="small log-col-prompt log-prompt" title="${esc(e.prompt || '')}">${e.prompt
              ? esc(cut(e.prompt, 90))
              : '<span class="muted">—</span>'}</td>
            <td class="small muted log-col-protocol">${esc(LOG_PROTOCOLS[e.protocol] || e.protocol || '—')}${e.stream ? ' · SSE' : ''}</td>
            <td class="small">${e.status >= 400
              ? '<span class="badge crit" title="' + esc(logErrorLabel(e)) + '">' + e.status + '</span>'
              : '<span class="badge ok">' + e.status + '</span>'}</td>
            <td class="small log-col-tokens">${fmtNum(e.prompt_tokens + e.completion_tokens)}</td>
            <td class="small muted">${fmtLogLatency(e.latency_ms)}</td>
            <td class="small muted">${iconBtn('eye', 'Показать подробности записи', {
              onclick: `openLogEntry(${e.id})`, 'aria-haspopup': 'dialog',
            })}</td>
          </tr>`).join('') || '<tr><td colspan="8" class="muted">Записей нет</td></tr>'}
        </tbody>
      </table></div>
    </section>`;
  if (state.logSelected != null) openLogEntry(state.logSelected);
}

// logsPage переключает страницу журнала: -1 — назад, 1 — вперёд.
function logsPage(delta) {
  const size = LOG_PAGE_SIZE;
  let off = state.logOffset + delta * size;
  if (off < 0) off = 0;
  if (state.logTotal > 0 && off >= state.logTotal) {
    off = Math.floor((state.logTotal - 1) / size) * size;
  }
  state.logOffset = off;
  state.logSelected = null;
  go('logs');
}

// exportLogs скачивает журнал файлом CSV: сервер отдаёт его вложением.
// Отбор передаётся тот же, что действует на экране.
function exportLogs() {
  const q = logQuery();
  window.location.href = '/api/logs/export' + (q ? '?' + q : '');
}

// purgeLogs удаляет записи журнала старше введённого числа дней (0 — все).
async function purgeLogs() {
  const field = document.getElementById('log-days');
  const raw = field.value.trim();
  const days = Number(raw);
  if (raw === '' || !Number.isFinite(days) || days < 0 || !Number.isInteger(days)) {
    toast('Укажите целое число дней (0 — удалить все записи)', true);
    field.focus();
    return;
  }
  const ok = await confirmDialog({
    title: days === 0 ? 'Удалить весь журнал?' : 'Удалить старые записи?',
    text: days === 0
      ? 'Будут удалены все записи журнала. Отменить это действие нельзя.'
      : `Будут удалены записи старше ${days} дн. Отменить это действие нельзя.`,
    ok: 'Удалить',
    danger: true,
  });
  if (!ok) return;
  try {
    const r = await api('/api/logs/purge', { method: 'POST', body: { days } });
    toast('Удалено записей: ' + fmtNum(r.deleted));
    state.logOffset = 0;
    state.logSelected = null;
    state.overviewErrors = [];
  } catch (e) { toast(e.message, true); }
}

/* ---------- карточка записи журнала ---------- */

// fmtDateTime — полная дата и время: toLocaleString('ru-RU') ставит запятую между датой и временем.
function fmtDateTime(iso) {
  if (!iso) return '—';
  const d = new Date(iso);
  if (isNaN(d)) return '—';
  const p = (n) => String(n).padStart(2, '0');
  return `${p(d.getDate())}.${p(d.getMonth() + 1)}.${d.getFullYear()} `
    + `${p(d.getHours())}:${p(d.getMinutes())}:${p(d.getSeconds())}`;
}

function logEntry(id) {
  return (state.logEntries || []).find((x) => x.id === id) ||
    (state.overviewErrors || []).find((x) => x.id === id);
}

// Данные окна уже загружены журналом или обзором.
function openLogEntry(id) {
  const e = logEntry(id);
  if (!e || document.getElementById('log-detail')) return;
  state.logSelected = id;
  document.querySelectorAll('[data-log-id]').forEach((row) => {
    row.classList.toggle('log-selected', Number(row.dataset.logId) === id);
  });
  const token = (state.logTokens || []).find((t) => t.id === e.token_id) || {};
  const key = (state.logKeys || []).find((k) => k.id === e.key_id) || {};
  const fact = (name, val) => `<div><span class="log-fact-k">${name}</span><span class="log-fact-v">${val}</span></div>`;
  const tokenLabel = esc(token.name || '#' + e.token_id)
    + (token.prefix ? ` <span class="muted">${esc(token.prefix)}</span>` : '');
  const proto = esc(LOG_PROTOCOLS[e.protocol] || e.protocol || '—') + (e.stream ? ' · SSE' : '');
  const canViewRequestText = state.role === 'admin' || state.logCanViewRequestText;
  const truncated = (e.prompt || '').length >= 2000;

  const wrap = document.createElement('div');
  wrap.className = 'modal-backdrop log-detail';
  wrap.id = 'log-detail';
  wrap.innerHTML = consoleDialog('Запрос #' + e.id, `
      <div class="row"><span class="badge ${e.status >= 400 ? 'crit' : 'ok'}">HTTP ${e.status}</span></div>
      ${e.status >= 400 ? `<p class="console-error"><strong>${esc(logErrorLabel(e))}</strong>
        ${e.error_type ? `<code>${esc(e.error_type)}</code>` : ''}</p>` : ''}
      ${state.role === 'admin' ? logTraceHTML(e.trace) : ''}
      ${e.trace?.branch_context ? `<section class="log-trace" aria-label="Контекст ветки">
        <h3>Контекст ветки</h3>${branchContextHTML(e.trace.branch_context)}
        <p class="muted small">Замер 1С · ${fmtDateTime(e.trace.branch_context.measured_at)}</p>
      </section>` : ''}
      ${logServerToolsHTML(e.trace?.server_tools)}
      <div class="log-facts">
        ${fact('Токен', tokenLabel)}
        ${fact('Ключ', esc(key.name || '#' + e.key_id))}
        ${fact('Протокол', proto)}
        ${fact('Модель', esc(e.model || '—'))}
        ${fact('Входные токены', fmtNum(e.prompt_tokens))}
        ${fact('Выходные токены', fmtNum(e.completion_tokens))}
        ${fact('Из кэша', fmtNum(e.cached_tokens) + (e.prompt_tokens > 0 ? ' · ' + fmtPct(e.cached_tokens / e.prompt_tokens * 100) + ' входных' : ''))}
        ${fact('Задержка', fmtLogLatency(e.latency_ms))}
      </div>
      ${token.id || key.id ? `<div class="row console-related">
        ${token.id ? `<button class="console-link" onclick="filterJournalToken(${token.id})">Запросы токена</button>` : ''}
        ${key.id ? `<button type="button" class="console-link" onclick="closeLogEntry(); openKey(${key.id})">Статистика ключа</button>` : ''}
      </div>` : ''}
      <div class="row" style="align-items:center;margin:0 0 6px">
        <h3 style="margin:0">Запрос</h3>
        <span class="spacer"></span>
        ${e.prompt ? iconBtn('copy', 'Копировать текст запроса', `copyLogPrompt(${e.id})`) : ''}
      </div>
      ${canViewRequestText
        ? `${e.prompt
          ? `<pre class="log-full">${esc(e.prompt)}</pre>`
          : '<p class="muted small">Текст запроса не сохранён.</p>'}
          <p class="muted small" style="margin:8px 0 0">Последняя реплика пользователя${truncated
            ? ', обрезана до 2000 символов' : ''}. Ответ модели в журнале не хранится.</p>`
        : '<p class="muted small">Просмотр текста запроса выключен для этой учётной записи.</p>'}`,
    '',
    { subtitle: fmtDateTime(e.ts) });
  mountDialog(wrap, closeLogEntry);
  wrap.returnFocus = document.querySelector('[data-log-id].log-selected button') ||
    document.querySelector('.nav button[data-view="logs"]');
}

function logTraceHTML(trace) {
  if (!trace) return `<section class="log-trace" aria-label="Этапы запроса">
    <h3>Этапы запроса</h3>
    <p class="muted small">Для этой записи замеров нет. Чтобы увидеть этапы, отправьте новый запрос из IDE через шлюз и откройте его в журнале.</p>
  </section>`;
  const dialog = { new: 'Новый диалог', reused: 'Продолжен диалог', recovered: 'Восстановлен диалог' };
  const events = [
    ['Первый пакет от Напарника', trace.first_packet_ms],
    ['Первый подтверждённый фрагмент', trace.first_reply_ms],
  ].filter(([, ms]) => ms != null).sort((a, b) => a[1] - b[1]);
  return `<section class="log-trace" aria-label="Этапы запроса">
    <div class="row"><h3>Этапы запроса</h3><span class="spacer"></span>
      ${Object.hasOwn(dialog, trace.dialog) ? `<span class="badge">${dialog[trace.dialog]}</span>` : ''}
    </div>
    <dl>
      <div><dt>Ожидание в очереди</dt><dd>${fmtLogLatency(trace.queue_ms)}</dd></div>
      ${events.map(([label, ms]) => `<div><dt>${label}</dt><dd>+${fmtLogLatency(ms)}</dd></div>`).join('')}
      <div><dt>Движок завершил обработку</dt><dd>+${fmtLogLatency(trace.engine_ms)}</dd></div>
    </dl>
    <p class="muted small">Время со знаком «+» отсчитывается от входа запроса в движок шлюза.</p>
  </section>`;
}

function serverToolCallStatus(tool) {
  return tool.status === 'rejected' ? 'Отклонён' : tool.status === 'accepted' ? 'Разрешён' : 'Получен прогресс';
}

function serverToolCallStages(tool) {
  const results = { ok: 'Есть результат', error: 'Ошибка инструмента', timeout: 'Превышено время ожидания', ignored: 'Вызов пропущен' };
  return [
    tool.progress_ms != null ? `Первый прогресс +${fmtLogLatency(tool.progress_ms)}` : '',
    tool.acknowledged_ms != null ? `Подтверждение 1С +${fmtLogLatency(tool.acknowledged_ms)}` : '',
    tool.result_status && Object.hasOwn(results, tool.result_status) ? results[tool.result_status] : '',
    tool.duration_ms != null ? `От первого прогресса до результата ${fmtLogLatency(tool.duration_ms)}` : '',
    tool.reply_wait_ms != null ? `До следующего ответа после разрешения ${fmtLogLatency(tool.reply_wait_ms)}` : '',
    tool.progress_ms != null && !tool.result_status ? 'Отдельный результат не получен' : '',
  ].filter(Boolean).map(esc).join(' · ');
}

function logServerToolsHTML(tools) {
  if (!tools?.length) return '';
  const groups = new Map();
  for (const tool of tools) {
    if (!groups.has(tool.name)) groups.set(tool.name, []);
    groups.get(tool.name).push(tool);
  }
  return `<section class="log-trace" aria-label="Серверные инструменты">
    <h3>Серверные инструменты</h3>
    <dl class="tool-trace-list">${[...groups].map(([name, calls]) => {
      const statuses = new Set(calls.map(serverToolCallStatus));
      const status = statuses.size === 1 ? statuses.values().next().value : 'Разные статусы';
      const multiple = calls.length > 1;
      const stages = multiple ? '' : serverToolCallStages(calls[0]);
      return `<div><dt title="${esc(name)}">${esc(serverToolLabel(name))}
        ${multiple ? `<span class="badge" aria-label="Вызовов: ${calls.length}">×${fmtNum(calls.length)}</span>` : ''}</dt><dd>${status}</dd>
        ${multiple ? `<dd class="tool-trace-meta"><details class="tool-trace-calls"><summary>Подробнее о вызовах</summary>
          <ol>${calls.map((call) => {
            const details = serverToolCallStages(call);
            return `<li>${serverToolCallStatus(call)}${details ? `<p class="muted">${details}</p>` : ''}</li>`;
          }).join('')}</ol></details></dd>` : ''}
        ${stages ? `<dd class="tool-trace-meta muted small">${stages}</dd>` : ''}</div>`;
    }).join('')}</dl>
  </section>`;
}

function closeLogEntry() {
  const wrap = document.getElementById('log-detail');
  if (!wrap) return;
  const row = document.querySelector('[data-log-id].log-selected');
  row?.classList.remove('log-selected');
  state.logSelected = null;
  removeDialog(wrap);
}

function filterJournalToken(id) {
  closeLogEntry();
  state.logFilter = { tokenId: String(id), protocol: '', statusGroup: '', from: '', to: '' };
  state.logOffset = 0;
  state.logSelected = null;
  go('logs');
}

function copyLogPrompt(id) {
  const e = logEntry(id);
  if (e && e.prompt) copy(e.prompt);
}

/* ---------- слушатели ---------- */

async function renderListeners(main, revision) {
  const listeners = await api('/api/listeners');
  if (revision !== state.viewRevision) return;
  state.listeners = listeners;
  paintListeners(main);
}

// duplicateAddrs возвращает адреса, которые заняты несколькими включёнными слушателями.
// Выключенные записи порт не занимают, поэтому с ними дубль допустим.
function duplicateAddrs(list) {
  const seen = new Set();
  const dup = new Set();
  list.forEach((l) => {
    if (l.disabled) return;
    const addr = String(l.addr || '').trim();
    if (!addr) return;
    if (seen.has(addr)) dup.add(addr);
    else seen.add(addr);
  });
  return dup;
}

function paintListeners(main) {
  const dup = duplicateAddrs(state.listeners);
  main.innerHTML = `
    <header class="row page-heading">
      <h1>Слушатели ${infoBtn('Можно слушать несколько портов одновременно. Для доступа из локальной сети укажите 0.0.0.0:порт. Админку держите на 127.0.0.1, если не нужен удалённый доступ.', 'Про слушателей')}</h1>
      <div class="row page-actions">
        <button type="button" class="btn ghost" onclick="addListenerRow()">Добавить слушатель</button>
        <button type="button" class="btn primary" onclick="saveListeners()">Сохранить</button>
      </div>
    </header>
    <section class="card console-panel">
      <div class="row card-head"><span class="muted small">Включено: ${fmtNum(state.listeners.filter((l) => !l.disabled).length)} из ${fmtNum(state.listeners.length)}</span></div>
      <table class="console-listener-table">
        <thead><tr><th>Включён</th><th>Адрес</th><th>Тип</th><th>Действия</th></tr></thead>
        <tbody id="listeners-body">
          ${state.listeners.map((l, i) => listenerRow(l, i, dup)).join('') || '<tr><td colspan="4" class="muted">Слушателей нет — добавьте хотя бы один.</td></tr>'}
        </tbody>
      </table>
      ${dup.size ? `<p class="field-error">Адрес ${esc([...dup][0])} занят двумя включёнными слушателями — выключите один или измените порт.</p>` : ''}
    </section>`;
}

function listenerRow(l, i, dup) {
  const kinds = [
    { value: 'gateway', label: 'gateway — шлюз для IDE' },
    { value: 'admin', label: 'admin — админка' },
    { value: 'metrics', label: 'metrics — Prometheus' },
  ];
  const addr = String(l.addr || '').trim();
  const clash = dup && dup.has(addr);
  const tls = l.cert_file && l.key_file
    ? ' <span class="badge ok" title="Слушатель работает по HTTPS">https</span>'
    : '';
  const tlsTitle = tls ? 'Изменить сертификат' : 'Включить HTTPS (сертификат)';
  return `<tr>
    <td>
      <label class="switch" title="${l.disabled ? 'Включить слушатель' : 'Выключить слушатель'}">
        <input type="checkbox" aria-label="Включён слушатель ${esc(addr)}" ${l.disabled ? '' : 'checked'} onchange="setListenerEnabled(${i}, this.checked)">
        <span class="track"><span class="knob"></span></span>
      </label>
    </td>
    <td><input value="${esc(l.addr)}" aria-label="Адрес слушателя ${i + 1}" data-addr="${i}" class="mono ${clash ? 'invalid' : ''}"${clash ? ' title="Этот адрес уже занят другим включённым слушателем"' : ''}></td>
    <td>${ddHTML('lkind-' + i, kinds, l.kind, '', 'data-kind="' + i + '"')}${tls}</td>
    <td class="actions">${iconBtn('lock', tlsTitle, 'listenerTLS(' + i + ')', tls ? 'ok' : '')}${iconBtn('trash', 'Удалить слушатель', 'removeListenerRow(' + i + ')', 'danger')}</td>
  </tr>`;
}

// listenerTLS открывает диалог с путями к сертификату и ключу. Пустая пара
// означает HTTP; заполненная — HTTPS. Один путь без другого сервер не примет.
function listenerTLS(i) {
  syncListenerInputs();
  const l = state.listeners[i];
  if (!l) return;
  const wrap = document.createElement('div');
  wrap.className = 'modal-backdrop';
  wrap.id = 'listener-tls-modal';
  wrap.innerHTML = consoleDialog('Настройка HTTPS', `
      <p class="muted small">Укажите пути к обоим файлам PEM на сервере. Пустые поля оставляют HTTP.</p>
      <div class="dialog-form-grid">
        <label>Сертификат и цепочка<input id="ltls-cert" value="${esc(l.cert_file || '')}" placeholder="C:\\certs\\server.crt"></label>
        <label>Ключ без пароля<input id="ltls-key" value="${esc(l.key_file || '')}" placeholder="C:\\certs\\server.key"></label>
      </div>
      <p class="field-error" id="ltls-err" role="alert" hidden></p>`,
    `<button type="button" class="btn ghost" data-act="clear">Снять HTTPS</button>
     <button type="button" class="btn ghost" data-dialog-close>Отмена</button>
     <button type="button" class="btn primary" data-act="ok">Применить</button>`,
    { subtitle: l.addr || '' });
  const close = () => removeDialog(wrap);
  wrap.addEventListener('click', (e) => {
    const act = e.target.closest('[data-act]');
    if (!act) return;
    if (act.dataset.act === 'clear') {
      delete l.cert_file;
      delete l.key_file;
      close();
      paintListeners(document.getElementById('main'));
      return toast('HTTPS снят — нажмите «Сохранить»');
    }
    const cert = wrap.querySelector('#ltls-cert').value.trim();
    const key = wrap.querySelector('#ltls-key').value.trim();
    const err = wrap.querySelector('#ltls-err');
    if (!!cert !== !!key) {
      err.textContent = 'Нужны оба файла — и сертификат, и ключ';
      err.hidden = false;
      return;
    }
    if (cert) { l.cert_file = cert; l.key_file = key; }
    else { delete l.cert_file; delete l.key_file; }
    close();
    paintListeners(document.getElementById('main'));
    toast(cert ? 'HTTPS настроен — нажмите «Сохранить»' : 'HTTPS снят — нажмите «Сохранить»');
  });
  mountDialog(wrap, close, '#ltls-cert');
}

// syncListenerInputs переносит правки из полей ввода в state,
// чтобы они не терялись при перерисовке таблицы.
function syncListenerInputs() {
  document.querySelectorAll('[data-addr]').forEach((el, i) => {
    if (state.listeners[i]) state.listeners[i].addr = el.value;
  });
  document.querySelectorAll('.dd[data-kind]').forEach((el, i) => {
    if (state.listeners[i]) state.listeners[i].kind = ddValue(el.id);
  });
}

function addListenerRow() {
  syncListenerInputs();
  // Новый слушатель добавляется выключенным: включаешь осознанно, когда адрес и тип проверены.
  state.listeners.push({ addr: '127.0.0.1:47833', kind: 'gateway', disabled: true });
  paintListeners(document.getElementById('main'));
}

// listenerPayload собирает тело запроса из state, сохраняя выключенные слушатели
// и пути к сертификату: иначе «Применить» стирал бы cert_file/key_file из конфига.
function listenerPayload() {
  return state.listeners
    .map((l) => {
      const out = { addr: String(l.addr || '').trim(), kind: l.kind, disabled: !!l.disabled };
      if (l.cert_file) out.cert_file = l.cert_file;
      if (l.key_file) out.key_file = l.key_file;
      return out;
    })
    .filter((l) => l.addr !== '');
}

// setListenerEnabled включает и выключает слушатель сразу, без кнопки «Применить».
// Если адрес уже занят другим включённым слушателем, строки остаются на месте,
// а поля с адресом подсвечиваются как ошибка.
async function setListenerEnabled(i, on) {
  syncListenerInputs();
  const l = state.listeners[i];
  if (!l) return;
  l.disabled = !on;
  const dup = duplicateAddrs(state.listeners);
  if (dup.size) {
    paintListeners(document.getElementById('main'));
    toast('Адрес ' + [...dup][0] + ' уже занят другим включённым слушателем', true);
    return;
  }
  try {
    await api('/api/listeners', { method: 'PUT', body: listenerPayload() });
    toast(on ? 'Слушатель включён' : 'Слушатель выключен');
    go('listeners');
  } catch (e) {
    toast(e.message, true);
    // Не перечитываем список с сервера: иначе несохранённые правки (например,
    // только что добавленная строка) пропадут из таблицы.
    paintListeners(document.getElementById('main'));
  }
}

function removeListenerRow(i) {
  syncListenerInputs();
  state.listeners.splice(i, 1);
  paintListeners(document.getElementById('main'));
}

async function saveListeners() {
  syncListenerInputs();
  const list = listenerPayload();
  if (!list.length) return toast('Нужен хотя бы один слушатель', true);
  const dup = duplicateAddrs(list);
  if (dup.size) {
    paintListeners(document.getElementById('main'));
    return toast('Адрес ' + [...dup][0] + ' уже занят другим включённым слушателем', true);
  }
  try {
    await api('/api/listeners', { method: 'PUT', body: list });
    toast('Слушатели применены');
    go('listeners');
  } catch (e) { toast(e.message, true); }
}

/* ---------- настройки ---------- */

const SERVER_TOOL_INFO = {
  mcp__web__fetch: ['Чтение веб-страниц', 'Запрашивает содержимое веб-страницы по адресу.'],
  'mcp__knowledge-hub__Search_ITS': ['Поиск по ИТС', 'Ищет материалы в информационной системе 1С:ИТС.'],
  'mcp__knowledge-hub__Fetch_ITS': ['Чтение ИТС', 'Получает содержимое материала 1С:ИТС.'],
  'mcp__knowledge-hub__Search_Documentation': ['Поиск по документации', 'Ищет материалы в документации 1С.'],
  'mcp__knowledge-hub__Fetch_Documentation': ['Чтение документации', 'Получает содержимое раздела документации 1С.'],
  'mcp__syntax-checker__validate': ['Проверка синтаксиса', 'Проверяет синтаксис переданного кода.'],
  RenameChat: ['Переименование чата', 'Меняет название диалога.'],
};

function serverToolLabel(name) {
  return Object.hasOwn(SERVER_TOOL_INFO, name) ? SERVER_TOOL_INFO[name][0] : name;
}

async function renderServerToolStats(main, revision) {
  const filter = new URLSearchParams({ days: state.serverToolStatsDays });
  if (state.serverToolStatsUntil) filter.set('until', state.serverToolStatsUntil);
  const { enabled, rows, today } = await api('/api/server-tools/stats?' + filter);
  if (revision !== state.viewRevision) return;
  const groups = new Map();
  for (const row of rows) {
    if (!groups.has(row.day)) groups.set(row.day, []);
    groups.get(row.day).push(row);
  }
  main.innerHTML = `
    <header class="row page-heading">
      <h1>Серверные инструменты ${infoBtn('Счётчики учитывают запросы 1С на вызов инструмента по местному времени сервера. «Разрешено» означает решение шлюза. Описания известных инструментов взяты из подсказок шлюза. Счётчики хранятся отдельно от журнала запросов.', 'О статистике инструментов')}</h1>
      <label class="switch">
        <input type="checkbox" role="switch" onchange="saveServerToolStats(this)" ${enabled ? 'checked' : ''}>
        <span class="track"><span class="knob"></span></span><span>Собирать статистику</span>
      </label>
    </header>
    <section class="card console-panel">
      <div class="row card-head tool-stats-filters">
        <label class="inline-label">Период <select oninput="state.serverToolStatsDays=this.value;go('tool-stats')">
          ${[['1', 'Один день'], ['7', '7 дней'], ['30', '30 дней']].map(([days, label]) =>
            `<option value="${days}" ${days === state.serverToolStatsDays ? 'selected' : ''}>${label}</option>`).join('')}
        </select></label>
        <label class="inline-label">До <input type="date" value="${esc(state.serverToolStatsUntil || today)}" max="${esc(today)}" onchange="state.serverToolStatsUntil=this.value;go('tool-stats')"></label>
        ${iconBtn('refresh', 'Обновить статистику', "go('tool-stats')")}
        <button type="button" class="btn danger" onclick="purgeServerToolStats(this)">Очистить статистику</button>
      </div>
      ${groups.size ? `<table class="tool-stats-table">
        <thead><tr><th scope="col">Инструмент</th><th scope="col">Всего</th><th scope="col">Разрешено</th><th scope="col">Отклонено</th></tr></thead>
        ${[...groups].map(([date, tools]) => `<tbody><tr class="tool-stats-date"><th colspan="4" scope="rowgroup">${date === today ? 'Сегодня · ' : ''}${esc(date.split('-').reverse().join('.'))}</th></tr>
          ${tools.map(({ name, allowed, rejected }) => {
            const description = Object.hasOwn(SERVER_TOOL_INFO, name) ? SERVER_TOOL_INFO[name][1] : '';
            return `<tr><td title="${esc(name)}">${esc(serverToolLabel(name))}${description ? `<small class="muted">${esc(description)}</small>` : ''}</td>
              <td>${fmtNum(allowed + rejected)}</td><td>${fmtNum(allowed)}</td><td>${fmtNum(rejected)}</td></tr>`;
          }).join('')}</tbody>`).join('')}
      </table>` : `<p class="muted">${enabled ? 'За выбранный период вызовов пока нет.' : 'Включите сбор, чтобы видеть вызовы по дням.'}</p>`}
    </section>`;
}

async function purgeServerToolStats(button) {
  button.disabled = true;
  try {
    const ok = await confirmDialog({
      title: 'Очистить статистику инструментов?',
      text: 'Будут удалены счётчики за все дни. Если сбор включён, новые вызовы начнут новый подсчёт.',
      ok: 'Очистить',
      danger: true,
    });
    if (!ok) return;
    await api('/api/server-tools/stats', { method: 'DELETE' });
    toast('Статистика инструментов очищена');
    if (state.view === 'tool-stats') go('tool-stats');
  } catch (e) { toast(e.message, true); }
  finally { button.disabled = false; }
}

async function saveServerToolStats(field) {
  const enabled = field.checked;
  field.disabled = true;
  try {
    await api('/api/settings', { method: 'PUT', body: { collect_server_tool_stats: enabled } });
    if (field.isConnected) go('tool-stats');
  } catch (e) {
    field.checked = !enabled;
    toast(e.message, true);
  } finally {
    field.disabled = false;
  }
}

function serverToolRulesHTML(rules, observed, inherited) {
  const recent = new Set(observed || []);
  const names = [...new Set([...Object.keys(SERVER_TOOL_INFO), ...recent,
    ...Object.keys(rules || {}), ...Object.keys(inherited || {})])];
  const global = inherited === undefined;
  return `<div class="server-tool-rules" data-server-tool-rules>${names.map((name, index) => {
    const [label, description] = Object.hasOwn(SERVER_TOOL_INFO, name) ? SERVER_TOOL_INFO[name]
      : [name.split('__').at(-1).replace(/([a-z0-9])([A-Z])/g, '$1 $2').replace(/_+/g, ' ').trim() || 'Инструмент'];
    const id = `server-tool-${global ? 'global' : 'key'}-${index}`;
    const defaultAllowed = !inherited || !Object.hasOwn(inherited, name) || inherited[name] !== false;
    const overridden = Object.hasOwn(rules || {}, name);
    const allowed = overridden ? rules[name] : defaultAllowed;
    const defaultLabel = global ? 'Сбросить к настройке по умолчанию' : 'Использовать общее правило';
    return `<div class="server-tool-rule">
      <div class="server-tool-name">
        <label id="${id}-label" for="${id}">${esc(label)}</label>
        <button type="button" class="info-btn" aria-label="Об инструменте ${esc(label)}" aria-controls="${id}-info" aria-expanded="false" onclick="toggleServerToolInfo(this)">i</button>
        ${recent.has(name) ? '<span class="badge">В журнале</span>' : ''}
      </div>
      <label class="switch server-tool-switch">
        <input id="${id}" type="checkbox" role="switch" aria-labelledby="${id}-label"
          data-tool-name="${esc(name)}" data-tool-default="${defaultAllowed}" ${overridden ? 'data-tool-override' : ''}
          oninput="updateServerToolSwitch(this)" ${allowed ? 'checked' : ''}>
        <span class="track" aria-hidden="true"><span class="knob"></span></span>
        <span class="switch-label">${allowed ? 'Включён' : 'Выключен'}</span>
      </label>
      <div id="${id}-info" class="server-tool-help muted small" hidden>
        ${description ? `<p>${esc(description)}</p>` : ''}
        <p>Техническое имя <code>${esc(name)}</code></p>
        <p>${global ? 'По умолчанию инструмент включён.' : `В общих настройках инструмент ${defaultAllowed ? 'включён' : 'выключен'}.`}</p>
        <button type="button" class="console-link" data-reset-tool-rule onclick="resetServerToolSwitch(this)" ${overridden ? '' : 'hidden'}>${defaultLabel}</button>
        ${observed ? `<p>${recent.has(name) ? 'Вызов есть в недавних записях журнала.' : 'В недавних записях журнала вызов не найден.'}</p>` : ''}
      </div>
    </div>`;
  }).join('')}</div>`;
}

function toggleServerToolInfo(button) {
  const panel = document.getElementById(button.getAttribute('aria-controls'));
  panel.hidden = !panel.hidden;
  button.setAttribute('aria-expanded', String(!panel.hidden));
}

function updateServerToolSwitch(field, overridden = true) {
  syncDialogSwitch(field);
  field.toggleAttribute('data-tool-override', overridden);
  field.closest('.server-tool-rule').querySelector('[data-reset-tool-rule]').hidden = !overridden;
}

function resetServerToolSwitch(button) {
  const field = button.closest('.server-tool-rule').querySelector('input[data-tool-name]');
  field.checked = field.dataset.toolDefault === 'true';
  updateServerToolSwitch(field, false);
  field.focus();
  if (field.closest('#s_tools')) updateSettingsDirty();
}

function readServerToolRules(root) {
  return Object.fromEntries([...root.querySelectorAll('input[data-tool-name][data-tool-override]')]
    .map((field) => [field.dataset.toolName, field.checked]));
}

async function loadKeyServerTools(wrap, key) {
  const root = wrap.querySelector('[data-key-server-tools]');
  try {
    const [settings, observed] = await Promise.all([api('/api/settings'), api(`/api/server-tools?key_id=${key.id}`)]);
    if (!wrap.isConnected) return;
    root.innerHTML = `<p class="muted small">Настройки действуют для токенов этого ключа.</p>
      ${serverToolRulesHTML(key.server_tool_rules, observed, settings.server_tool_rules || {})}`;
  } catch (e) {
    if (wrap.isConnected) root.textContent = e.message;
  }
}

async function renderSettings(main, revision) {
  const [s, observed] = await Promise.all([api('/api/settings'), api('/api/server-tools').catch(() => null)]);
  if (state.view !== 'settings' || revision !== state.viewRevision) return;
  state.settings = s;
  main.innerHTML = `
    <header class="row page-heading">
      <h1>Настройки</h1>
      <div class="row page-actions">
        <span id="settings-dirty" class="muted small" role="status"></span>
        <button type="button" class="btn primary" onclick="saveSettings()">Сохранить</button>
      </div>
    </header>

    <div class="console-settings">
    <section class="card console-panel console-settings-tile row">
      <h2>Подключение ${infoBtn('ID модели показывается в инструкциях для IDE и в <code>/v1/models</code>. Допустимы латиница, цифры и <code>- _ . : /</code>.', 'Про ID модели')}</h2>
      <span class="spacer"></span>
      <label class="console-model-field inline-label">ID модели
        <input id="s_model" value="${esc(s.model_id || 'naparnik')}" placeholder="naparnik">
      </label>
    </section>
    <section class="card console-panel console-settings-tile row">
      <h2>Перенос настроек ${infoBtn('Ключи, токены и настройки сохраняются в зашифрованном файле. Выгрузите файл и загрузите его на новом экземпляре с тем же паролем. При загрузке текущие ключи и токены заменяются содержимым файла.', 'Про перенос настроек')}</h2>
      <span class="spacer"></span>
      <div class="row">
        ${iconBtn('download', 'Выгрузить настройки', 'transferExportDialog()')}
        ${iconBtn('upload', 'Загрузить настройки', 'transferImportDialog()')}
      </div>
    </section>
    <section class="card console-panel console-settings-wide">
      <h2>Ответы и сессии ${infoBtn('Как шлюз отдаёт текст клиенту и держит диалог с Напарником. Длительности вводятся числом с единицей: 30s, 5m, 2h. Таймаут запроса применяется после перезапуска сервиса.', 'Про ответы и сессии')}</h2>
      <div class="console-settings-fields">
        <label>Режим потока по умолчанию
          ${ddHTML('s_stream', [
            { value: 'final', label: 'final — отдавать финальный текст' },
            { value: 'deltas', label: 'deltas — по мере готовности' },
          ], s.stream_mode, '', 'data-onchange="updateSettingsDirty"')}
        </label>
        <label>Порог авто-компактизации
          <input id="s_compact" type="number" step="0.05" min="0.1" max="1" value="${s.auto_compact_at}">
        </label>
        <label>TTL сессии
          <input id="s_ttl" value="${esc(s.session_ttl)}" placeholder="например, 2h"
            title="Число с единицей: 30s, 5m, 2h" oninput="this.classList.remove('invalid')">
        </label>
        <label>Таймаут запроса
          <input id="s_timeout" value="${esc(s.request_timeout)}" placeholder="например, 10m"
            title="Число с единицей: 30s, 5m, 2h" oninput="this.classList.remove('invalid')">
        </label>
      </div>
    </section>

    <section class="card console-panel console-settings-wide">
      <h2>Новые диалоги</h2>
      <div class="console-settings-fields">
        <label>Язык интерфейса
          <select id="s_ui_lang"><option value="ru">Русский</option><option value="en" ${s.conversation_defaults?.ui_language === 'en' ? 'selected' : ''}>English</option></select>
        </label>
        <label>Язык программирования
          <input id="s_programming_lang" value="${esc(s.conversation_defaults?.programming_language || '1c')}" placeholder="1c или java" maxlength="32">
        </label>
        <label>Язык комментариев
          <select id="s_comments_lang"><option value="ru">Русский</option><option value="en" ${s.conversation_defaults?.script_language === 'en' ? 'selected' : ''}>English</option></select>
        </label>
      </div>
    </section>
    <section class="card console-panel console-settings-wide" id="s_tools">
      <h2>Серверные инструменты ${infoBtn('Известные имена добавлены в шлюз. Пометка «В журнале» означает, что Напарник запрашивал инструмент в недавних записях. Публичный API 1С передаёт имя при вызове. Здесь задаются общие разрешения.', 'Про серверные инструменты')}</h2>
      <button type="button" class="console-link" onclick="go('tool-stats')">Статистика вызовов</button>
      ${observed === null ? '<p class="muted small">Не удалось прочитать имена инструментов из журнала.</p>' : ''}
      ${serverToolRulesHTML(s.server_tool_rules, observed)}
    </section>

    <section class="card console-panel settings-monitoring">
      <h2>Мониторинг и алерты ${infoBtn('Опрос бюджетов ключей и уведомления при смене уровня расхода. Период вводится числом с единицей: 30s, 5m, 1h (минимум 30s).', 'Про мониторинг')}</h2>
      <div class="console-settings-fields">
        <label>Период опроса бюджета
          <input id="s_poll" value="${esc(s.budget_poll_interval)}" placeholder="например, 5m"
            title="Число с единицей: 30s, 5m, 1h" oninput="this.classList.remove('invalid')">
        </label>
        <label>Порог предупреждения, %
          <input id="s_warn" type="number" min="1" max="99" value="${s.warn_percent}">
        </label>
        <label>Порог критический, %
          <input id="s_crit" type="number" min="1" max="100" value="${s.crit_percent}">
        </label>
      </div>
      <button type="button" class="console-link" onclick="go('alerts')">Каналы уведомлений</button>
    </section>
    <section class="card console-panel">
      <div class="card-head">
        <h2>Хранение журнала ${infoBtn('Срок автоочистки 0 отключает удаление по расписанию. Ручная очистка работает отдельно. Если не сохранять текст, метрики новых запросов останутся в журнале, а старые записи не изменятся.', 'Про хранение журнала')}</h2>
        <label class="switch" title="Хранить метрики новых запросов без текста">
          <input id="s_omit_request_text" type="checkbox" role="switch" aria-label="Без текста новых запросов" ${s.omit_request_text ? 'checked' : ''}>
          <span class="track" aria-hidden="true"><span class="knob"></span></span>
          <span class="switch-label">Без текста</span>
        </label>
      </div>
      <div class="row log-tools">
        <label class="inline-label">Автоочистка через
          <input id="s_log_retention" type="number" min="0" max="3650" step="1" value="${s.log_retention_days ?? 0}"> дней
        </label>
      </div>
      <div class="row log-tools">
        <label class="inline-label">Удалить сейчас записи старше <input id="log-days" type="number" min="0" max="3650" step="1" value="30"> дней</label>
        ${iconBtn('trash', 'Удалить записи', 'purgeLogs()', 'danger')}
      </div>
    </section>
    </div>`;
  state.settingsInitial = JSON.stringify(readSettingsForm());
  main.querySelectorAll('[id^="s_"], #s_tools input[data-tool-name]').forEach((field) => field.addEventListener('input', updateSettingsDirty));
}

/* ---------- уведомления ---------- */

const ALERT_CHANNELS = [
  {
    id: 'telegram', name: 'Telegram',
    help: 'Добавьте бота в чат или дайте ему право публиковать сообщения в канале.',
    fields: [
      { key: 'alert_telegram_token', id: 's_telegram', label: 'Токен бота', placeholder: '123456:…', secret: true },
      { key: 'alert_telegram_chat_id', id: 's_telegram_chat', label: 'ID чата или @имя', placeholder: '-100… или @канал' },
    ],
  },
  {
    id: 'mattermost', name: 'Mattermost',
    help: 'Сообщения приходят в канал, выбранный при создании вебхука.',
    fields: [{ key: 'alert_mattermost_webhook', id: 's_mattermost', label: 'URL входящего вебхука', placeholder: 'https://mattermost.example/hooks/…', secret: true }],
  },
  {
    id: 'yandex', name: 'Яндекс Мессенджер',
    help: 'Добавьте бота в чат и скопируйте идентификатор чата в Яндекс 360.',
    fields: [
      { key: 'alert_yandex_token', id: 'a_yandex_token', label: 'OAuth-токен бота', placeholder: 'Токен из Яндекс 360', secret: true },
      { key: 'alert_yandex_chat_id', id: 'a_yandex_chat', label: 'ID чата', placeholder: 'Например, 0/0/…' },
    ],
  },
  {
    id: 'webhook', name: 'JSON-вебхук',
    help: 'Для собственной интеграции с другими сервисами.',
    fields: [{ key: 'alert_webhook', id: 's_hook', label: 'URL вебхука', placeholder: 'https://…', secret: true }],
  },
];

function alertFieldHTML(field, settings) {
  const { id, key, label, placeholder, secret } = field;
  if (!secret) return `<label>${label}<input id="${id}" value="${esc(settings[key])}" placeholder="${placeholder}" autocomplete="off"></label>`;
  const saved = settings[key + '_configured'];
  return `<div class="alert-secret">
    <label>${label}<input id="${id}" type="password" autocomplete="new-password" placeholder="${saved ? 'Сохранено' : placeholder}"></label>
    <button type="button" class="btn ghost" onclick="toggleAlertSecret('${id}', this)" ${saved ? '' : 'hidden'}
      aria-label="Удалить сохранённое значение: ${label}" aria-pressed="false">Удалить</button>
  </div>`;
}

function syncAlertStatus(card, channel, settings) {
  const configured = channel.fields.every((field) => settings[field.key + (field.secret ? '_configured' : '')]);
  const badge = card.querySelector('[data-alert-status]');
  badge.textContent = configured ? 'Настроен' : 'Не настроен';
  badge.classList.toggle('ok', configured);
}

const ALERT_EVENTS = {
  warn: 'Предупреждение о расходе',
  crit: 'Критический расход',
  key_error: 'Ключ недоступен',
  key_recovered: 'Доступ восстановлен',
  test: 'Тестовое уведомление',
};

function alertRulesHTML(channel, settings) {
  const rules = settings.alert_rules || {};
  const enabled = Object.hasOwn(rules, channel.id) ? rules[channel.id] || [] : ['warn', 'crit'];
  return `<fieldset class="alert-rules"><legend>Отправлять при событиях</legend>
    ${Object.entries(ALERT_EVENTS).filter(([id]) => id !== 'test').map(([id, label]) =>
      `<label class="inline-label"><input type="checkbox" data-alert-rule="${id}" ${enabled.includes(id) ? 'checked' : ''}>${label}</label>`).join('')}
  </fieldset>`;
}

async function renderAlerts(main, revision) {
  const settings = await api('/api/settings');
  if (revision !== state.viewRevision) return;
  main.innerHTML = `
    <header class="row page-heading">
      <h1>Уведомления ${infoBtn('Можно подключить несколько каналов. Тестовое сообщение использует текущие поля, а автоматические уведомления — сохранённые настройки.', 'Про каналы уведомлений')}</h1>
      <div class="row page-actions">
        <span id="alerts-dirty" class="muted small" role="status"></span>
        <button type="button" class="btn ghost" onclick="openAlertHistory()">История доставки</button>
        <button type="button" class="btn primary" onclick="saveAlerts(this)">Сохранить</button>
      </div>
    </header>
    <div class="console-connect">
      <nav id="alert-choices" class="card console-panel console-clients" aria-label="Системы уведомлений">
        ${ALERT_CHANNELS.map((channel) => consoleChoiceButton(channel, channel.id === state.alertChannelId, 'pickAlertChannel', 'alert-panel-' + channel.id)).join('')}
      </nav>
      <div id="alert-panels">
      ${ALERT_CHANNELS.map((channel) => `<section id="alert-panel-${channel.id}" class="card console-panel alert-channel"
        aria-labelledby="alert-${channel.id}" ${channel.id === state.alertChannelId ? '' : 'hidden'}>
        <div class="row"><h2 id="alert-${channel.id}">${channel.name}</h2><span class="spacer"></span><span class="badge" data-alert-status></span></div>
        ${channel.fields.map((field) => alertFieldHTML(field, settings)).join('')}
        <p class="muted small">${channel.help}</p>
        ${alertRulesHTML(channel, settings)}
        <div class="row alert-channel-actions">
          <button type="button" class="btn ghost" onclick="testAlertChannel('${channel.id}', this)">Отправить тест</button>
          <span class="small" data-alert-result role="status"></span>
        </div>
      </section>`).join('')}
      </div>
    </div>`;
  main.querySelectorAll('.alert-channel').forEach((card, i) => syncAlertStatus(card, ALERT_CHANNELS[i], settings));
  state.alertsInitial = JSON.stringify(readAlertsForm());
  main.querySelectorAll('.alert-channel input').forEach((field) => field.addEventListener('input', updateAlertsDirty));
}

function pickAlertChannel(id) {
  state.alertChannelId = id;
  document.querySelectorAll('#alert-choices button').forEach((button) => {
    const selected = button.dataset.choice === id;
    button.setAttribute('aria-pressed', String(selected));
    document.getElementById(button.getAttribute('aria-controls')).hidden = !selected;
  });
}

function toggleAlertSecret(id, button) {
  const field = document.getElementById(id);
  const remove = !field.readOnly;
  field.value = '';
  field.readOnly = remove;
  field.placeholder = remove ? 'Будет удалено при сохранении' : 'Сохранено';
  button.textContent = remove ? 'Отменить удаление' : 'Удалить';
  button.setAttribute('aria-pressed', String(remove));
  updateAlertsDirty();
}

function readAlertField(field) {
  const input = document.getElementById(field.id);
  const value = input.value.trim();
  return field.secret && !input.readOnly && !value ? undefined : value;
}

function readAlertFields(channels) {
  return Object.fromEntries(channels.flatMap((channel) => channel.fields.map((field) => [field.key, readAlertField(field)])));
}

function readAlertsForm() {
  return {
    ...readAlertFields(ALERT_CHANNELS),
    alert_rules: Object.fromEntries(ALERT_CHANNELS.map(({ id }) => [
      id,
      [...document.querySelectorAll('#alert-panel-' + id + ' [data-alert-rule]:checked')].map((input) => input.dataset.alertRule),
    ])),
  };
}

function updateAlertsDirty() {
  const label = document.getElementById('alerts-dirty');
  if (label) label.textContent = JSON.stringify(readAlertsForm()) !== state.alertsInitial ? 'Есть несохранённые изменения' : '';
}

async function testAlertChannel(channel, button) {
  const status = button.parentElement.querySelector('[data-alert-result]');
  const body = { channel, ...readAlertFields(ALERT_CHANNELS.filter((item) => item.id === channel)) };
  button.disabled = true;
  status.textContent = 'Отправляем…';
  try {
    await api('/api/settings/alerts/test', { method: 'POST', body });
    status.textContent = 'Тестовое сообщение отправлено';
  } catch (err) {
    status.textContent = err.message;
  } finally {
    button.disabled = false;
  }
}

async function saveAlerts(button) {
  const body = readAlertsForm();
  const revision = state.viewRevision;
  button.disabled = true;
  try {
    const saved = await api('/api/settings', { method: 'PUT', body });
    if (state.viewRevision !== revision) return;
    document.querySelectorAll('.alert-channel').forEach((card, i) => {
      const channel = ALERT_CHANNELS[i];
      syncAlertStatus(card, channel, saved);
      for (const field of channel.fields) {
        if (!field.secret) continue;
        const input = document.getElementById(field.id);
        const clear = input.closest('.alert-secret').querySelector('button');
        const configured = saved[field.key + '_configured'];
        if (readAlertField(field) === body[field.key]) {
          input.value = '';
          input.readOnly = false;
          clear.textContent = 'Удалить';
          clear.setAttribute('aria-pressed', 'false');
        }
        if (!input.readOnly) input.placeholder = configured ? 'Сохранено' : field.placeholder;
        clear.hidden = !configured && !input.readOnly;
        delete body[field.key];
      }
    });
    state.alertsInitial = JSON.stringify(body);
    updateAlertsDirty();
    toast('Сохранено');
  } catch (err) {
    if (state.viewRevision === revision) toast(err.message, true);
  } finally {
    button.disabled = false;
  }
}

function openAlertHistory() {
  state.alertHistoryPages = [0];
  go('alert-history');
}

function filterAlertHistory(channel) {
  state.alertHistoryChannel = channel;
  openAlertHistory();
}

function pageAlertHistory(next) {
  if (next) state.alertHistoryPages.push(next);
  else state.alertHistoryPages.pop();
  go('alert-history');
}

async function renderAlertHistory(main, revision) {
  const params = new URLSearchParams({ before: state.alertHistoryPages.at(-1), channel: state.alertHistoryChannel });
  const { attempts, next_before: nextBefore } = await api('/api/alerts/history?' + params);
  if (revision !== state.viewRevision) return;
  const statuses = {
    sent: ['ok', 'Принято каналом'],
    failed: ['crit', 'Ошибка'],
    pending: ['', 'Отправляется'],
    unknown: ['warn', 'Исход неизвестен'],
  };
  main.innerHTML = `
    <header class="row page-heading">
      <h1>История доставки</h1>
      <button type="button" class="btn ghost" onclick="go('alerts')">Каналы и правила</button>
    </header>
    <section class="card console-panel">
      <div class="row card-head">
        <label class="inline-label">Канал <select onchange="filterAlertHistory(this.value)">
          <option value="">Все каналы</option>
          ${ALERT_CHANNELS.map(({id, name}) => `<option value="${id}" ${id === state.alertHistoryChannel ? 'selected' : ''}>${name}</option>`).join('')}
        </select></label>
        <span class="spacer"></span>
        ${iconBtn('refresh', 'Обновить историю', "go('alert-history')")}
      </div>
      ${attempts.length ? `<ul class="alert-attempts">
        ${attempts.map((attempt) => {
          const [style, label] = statuses[attempt.status] || statuses.unknown;
          const channel = ALERT_CHANNELS.find(({id}) => id === attempt.channel)?.name || attempt.channel;
          const event = ALERT_EVENTS[attempt.event.level] || attempt.event.level;
          const related = attempt.event.key_name || (attempt.event.key_id ? '#' + attempt.event.key_id : '');
          return `<li class="alert-attempt">
            <div class="row"><strong>${esc(event)}</strong><span class="badge ${style}">${label}</span></div>
            <span class="muted small">${esc(channel)} · ${fmtDateTime(attempt.ts)}${related ? ' · ' + esc(related) : ''}${attempt.retry_of ? ' · повтор #' + attempt.retry_of : ''}</span>
            ${attempt.error ? `<span class="small">${esc(attempt.error)}</span>` : ''}
            ${attempt.retryable ? `<button type="button" class="btn ghost" onclick="retryAlertDelivery(${attempt.id}, this)">Повторить</button>` : ''}
          </li>`;
        }).join('')}
      </ul>` : '<p class="muted small">Попыток доставки пока нет.</p>'}
      ${state.alertHistoryPages.length > 1 || nextBefore ? `<div class="row alert-history-pages">
        ${iconBtn('prev', 'Новые записи', 'pageAlertHistory(0)', '', state.alertHistoryPages.length < 2)}
        ${iconBtn('next', 'Более старые записи', `pageAlertHistory(${nextBefore})`, '', !nextBefore)}
      </div>` : ''}
    </section>`;
}

async function retryAlertDelivery(id, button) {
  button.disabled = true;
  const revision = state.viewRevision;
  try {
    await api('/api/alerts/history/' + id + '/retry', { method: 'POST' });
    toast('Канал принял уведомление');
  } catch (err) {
    toast(err.message, true);
  } finally {
    if (state.viewRevision === revision) openAlertHistory();
  }
}

/* ---------- форма системных настроек ---------- */

function readSettingsForm() {
  return {
    model_id: document.getElementById('s_model').value.trim(),
    stream_mode: ddValue('s_stream'),
    auto_compact_at: Number(document.getElementById('s_compact').value),
    session_ttl: document.getElementById('s_ttl').value.trim(),
    request_timeout: document.getElementById('s_timeout').value.trim(),
    budget_poll_interval: document.getElementById('s_poll').value.trim(),
    warn_percent: Number(document.getElementById('s_warn').value),
    crit_percent: Number(document.getElementById('s_crit').value),
    upstream_base: state.settings.upstream_base,
    conversation_defaults: {
      ui_language: document.getElementById('s_ui_lang').value,
      programming_language: document.getElementById('s_programming_lang').value.trim(),
      script_language: document.getElementById('s_comments_lang').value,
    },
    server_tool_rules: readServerToolRules(document.getElementById('s_tools')),
    log_retention_days: document.getElementById('s_log_retention').valueAsNumber,
    omit_request_text: document.getElementById('s_omit_request_text').checked,
  };
}

function updateSettingsDirty() {
  const label = document.getElementById('settings-dirty');
  if (label) label.textContent = JSON.stringify(readSettingsForm()) !== state.settingsInitial ? 'Есть несохранённые изменения' : '';
}

async function saveSettings() {
  // Длительности вводятся числом с единицей: 30s, 5m, 2h.
  const durationRe = /^([0-9]+(\.[0-9]+)?(ns|us|µs|ms|s|m|h))+$/;
  for (const [id, name] of [
    ['s_ttl', 'TTL сессии'],
    ['s_timeout', 'Таймаут запроса'],
    ['s_poll', 'Период опроса бюджета'],
  ]) {
    const el = document.getElementById(id);
    const valid = durationRe.test(el.value.trim());
    el.classList.toggle('invalid', !valid);
    if (!valid) {
      el.focus();
      return toast(name + ': укажите число с единицей, например 5m', true);
    }
  }

  const body = readSettingsForm();
  const retention = document.getElementById('s_log_retention');
  if (!Number.isInteger(body.log_retention_days) || !retention.checkValidity()) {
    retention.focus();
    return toast('Укажите срок хранения журнала от 0 до 3650 дней', true);
  }
  const initial = state.settingsInitial;
  const revision = state.viewRevision;
  try {
    const saved = await api('/api/settings', { method: 'PUT', body });
    if (state.viewRevision === revision && state.settingsInitial === initial) {
      state.settings = saved;
      state.settingsInitial = JSON.stringify(body);
      updateSettingsDirty();
    }
    toast('Сохранено');
  } catch (e) { toast(e.message, true); }
}

/* ---------- перенос настроек ---------- */

// downloadBase64 отдаёт файл из base64-строки: сервер присылает содержимое
// файла переноса в JSON, а браузер сохраняет его как обычную загрузку.
function downloadBase64(name, b64) {
  const bin = atob(b64);
  const bytes = new Uint8Array(bin.length);
  for (let i = 0; i < bin.length; i++) bytes[i] = bin.charCodeAt(i);
  const blob = new Blob([bytes], { type: 'application/json' });
  const url = URL.createObjectURL(blob);
  const a = document.createElement('a');
  a.href = url;
  a.download = name;
  document.body.appendChild(a);
  a.click();
  a.remove();
  setTimeout(() => URL.revokeObjectURL(url), 1000);
}

// transferExportDialog спрашивает пароль и выгружает файл переноса.
// Пароль обязателен: внутри ключи Напарника и значения токенов.
function transferExportDialog() {
  const wrap = document.createElement('div');
  wrap.className = 'modal-backdrop';
  wrap.innerHTML = consoleDialog('Выгрузить настройки', `
      <p class="muted small">В зашифрованный файл попадут ключи, токены, слушатели и настройки.</p>
      <div class="dialog-form-grid">
        <label>Пароль (не короче 8 символов)<input id="tr-pass" type="password" autocomplete="new-password"></label>
        <label>Повторите пароль<input id="tr-pass2" type="password" autocomplete="new-password"></label>
      </div>
      <p class="field-error" id="tr-err" role="alert" hidden></p>`,
    `<button type="button" class="btn ghost" data-dialog-close>Отмена</button>
     <button type="button" class="btn primary" data-act="ok">Выгрузить файл</button>`);
  const close = () => removeDialog(wrap);
  wrap.addEventListener('click', async (e) => {
    const act = e.target.closest('[data-act="ok"]');
    if (!act) return;
    const pass = wrap.querySelector('#tr-pass').value;
    const pass2 = wrap.querySelector('#tr-pass2').value;
    const err = wrap.querySelector('#tr-err');
    if (pass.length < 8) {
      err.textContent = 'Пароль короче 8 символов';
      err.hidden = false;
      return;
    }
    if (pass !== pass2) {
      err.textContent = 'Пароли не совпадают';
      err.hidden = false;
      return;
    }
    act.disabled = true;
    try {
      const r = await api('/api/transfer/export', { method: 'POST', body: { password: pass } });
      downloadBase64(r.filename, r.data);
      close();
      toast(`Выгружено: ключей ${r.keys}, токенов ${r.tokens}`);
    } catch (e2) {
      err.textContent = e2.message;
      err.hidden = false;
      act.disabled = false;
    }
  });
  mountDialog(wrap, close, '#tr-pass');
}

// transferImportDialog загружает файл переноса. Замена полная, поэтому
// сначала подтверждение, потом отправка.
function transferImportDialog() {
  const wrap = document.createElement('div');
  wrap.className = 'modal-backdrop';
  wrap.innerHTML = consoleDialog('Загрузить настройки', `
      <p class="console-error small">Файл заменит текущие ключи и токены. Токены, которых в нём нет, перестанут действовать.</p>
      <label>Файл переноса<input id="tr-file" type="file" accept=".json,application/json"></label>
      <label>Пароль файла<input id="tr-pass" type="password" autocomplete="current-password"></label>
      <p class="field-error" id="tr-err" role="alert" hidden></p>`,
    `<button type="button" class="btn ghost" data-dialog-close>Отмена</button>
     <button type="button" class="btn danger" data-act="ok">Заменить настройки</button>`);
  const close = () => removeDialog(wrap);
  wrap.addEventListener('click', async (e) => {
    const act = e.target.closest('[data-act="ok"]');
    if (!act) return;
    const fileEl = wrap.querySelector('#tr-file');
    const pass = wrap.querySelector('#tr-pass').value;
    const err = wrap.querySelector('#tr-err');
    const file = fileEl.files && fileEl.files[0];
    if (!file) {
      err.textContent = 'Выберите файл переноса';
      err.hidden = false;
      return;
    }
    act.disabled = true;
    try {
      const data = await fileToBase64(file);
      const r = await api('/api/transfer/import', { method: 'POST', body: { password: pass, data } });
      close();
      const warn = r.skipped ? `, пропущено токенов: ${r.skipped}` : '';
      toast(`Перенесено: ключей ${r.keys}, токенов ${r.tokens}${warn}`);
      if (r.warning) toast(r.warning, true);
      if (state.view === 'settings') go('settings');
    } catch (e2) {
      err.textContent = e2.message;
      err.hidden = false;
      act.disabled = false;
    }
  });
  mountDialog(wrap, close, '#tr-file');
}

// fileToBase64 читает файл и отдаёт только base64 без префикса data:.
function fileToBase64(file) {
  return new Promise((resolve, reject) => {
    const reader = new FileReader();
    reader.onload = () => {
      const s = String(reader.result || '');
      const i = s.indexOf(',');
      resolve(i >= 0 ? s.slice(i + 1) : s);
    };
    reader.onerror = () => reject(new Error('не удалось прочитать файл'));
    reader.readAsDataURL(file);
  });
}

/* ---------- подключение ---------- */

// Клиенты для страницы «Подключение». Флаг verified ставим вручную после проверки
// в самом клиенте: true — «Проверено», false — «Не проверено».
const CONNECT_CLIENTS = [
  {
    id: 'cline',
    name: 'Cline',
    note: 'Провайдер «OpenAI Compatible»',
    verified: true,
    text: (c) => `Provider: OpenAI Compatible
Base URL: ${c.openai_url}
API Key: ${c.token}
Model: ${c.model}`,
  },
  {
    id: 'kilo',
    name: 'Kilo Code',
    note: 'Провайдер «OpenAI Compatible»',
    verified: true,
    text: (c) => `Provider: OpenAI Compatible
Base URL: ${c.openai_url}
API Key: ${c.token}
Model: ${c.model}`,
  },
  {
    id: 'continue',
    name: 'Continue (VS Code, JetBrains)',
    note: '~/.continue/config.yaml',
    verified: true,
    text: (c) => `models:
  - name: Напарник
    provider: openai
    model: ${c.model}
    apiBase: ${c.openai_url}
    apiKey: ${c.token}`,
  },
  {
    id: 'zed',
    name: 'Zed',
    note: 'settings.json',
    verified: true,
    text: (c) => `"language_models": {
  "openai": {
    "api_url": "${c.openai_url}",
    "available_models": [
      { "name": "${c.model}", "max_tokens": 32000 }
    ]
  }
}`,
  },
  {
    id: 'jetbrains',
    name: 'JetBrains AI Assistant',
    note: 'свой OpenAI-совместимый провайдер',
    verified: false,
    text: (c) => `Base URL: ${c.openai_url}
API Key: ${c.token}
Model: ${c.model}`,
  },
  {
    id: 'qoder',
    name: 'Qoder',
    note: 'свой OpenAI-совместимый провайдер',
    verified: true,
    text: (c) => `Base URL: ${c.openai_url}
API Key: ${c.token}
Model: ${c.model}`,
  },
  {
    id: 'claude',
    name: 'Claude Code',
    note: 'переменные окружения',
    verified: false,
    proto: 'anthropic',
    text: (c) => `export ANTHROPIC_BASE_URL=${c.anthropic_url}
export ANTHROPIC_API_KEY=${c.token}
export ANTHROPIC_MODEL=${c.model}
claude`,
  },
  {
    id: 'dsh',
    name: 'DSH (DeepSeek Harness)',
    note: 'переменные окружения, Anthropic Messages',
    verified: true,
    proto: 'anthropic',
    text: (c) => `export ANTHROPIC_BASE_URL=${c.anthropic_url}
export ANTHROPIC_API_KEY=${c.token}
export ANTHROPIC_MODEL=${c.model}`,
  },
  {
    id: 'codex',
    proto: 'responses',
    name: 'Codex CLI',
    note: '~/.codex/config.toml',
    verified: true,
    // Codex CLI для своих провайдеров ходит в Responses API: wire_api = "responses".
    // Токен нужен без ограничения протокола или с OpenAI Responses — токен,
    // ограниченный Chat Completions, вернёт 403 protocol_not_allowed.
    text: (c) => `# ~/.codex/config.toml
model = "${c.model}"
model_provider = "naparnik"

[model_providers.naparnik]
name = "Naparnik"
base_url = "${c.openai_url}"
env_key = "NAPARNIK_API_KEY"
wire_api = "responses"

# PowerShell: токен живёт только в этом окне
$token = Read-Host 'Токен Напарника' -AsSecureString
$env:NAPARNIK_API_KEY = [System.Net.NetworkCredential]::new('', $token).Password
codex -m ${c.model} -c 'model_provider="naparnik"'`,
  },
  {
    id: 'grok',
    name: 'Grok Build',
    note: '~/.grok/config.toml',
    verified: true,
    proto: 'openai',
    text: (c) => `# ~/.grok/config.toml
[model.naparnik]
name = "Напарник"
model = "${c.model}"
base_url = "${c.openai_url}"
api_backend = "chat_completions"
env_key = "NAPARNIK_API_KEY"

# Выполните в PowerShell отдельно от файла config.toml
# $token = Read-Host 'Токен Напарника' -AsSecureString
# $env:NAPARNIK_API_KEY = [System.Net.NetworkCredential]::new('', $token).Password
# grok -m naparnik`,
  },
  {
    id: 'gemini',
    name: 'Gemini CLI',
    note: 'переменные окружения',
    verified: false,
    proto: 'gemini',
    text: (c) => `export GOOGLE_GEMINI_BASE_URL=${c.gemini_url}
export GEMINI_API_KEY=${c.token}
gemini --model ${c.model}`,
  },
  {
    id: 'opencode',
    name: 'OpenCode',
    note: 'opencode.jsonc',
    verified: true,
    text: (c) => `{
  "provider": {
    "naparnik": {
      "npm": "@ai-sdk/openai-compatible",
      "options": {
        "baseURL": "${c.openai_url}",
        "apiKey": "${c.token}"
      },
      "models": { "${c.model}": { "name": "Напарник" } }
    }
  }
}`,
  },
  {
    id: 'zcode',
    name: 'ZCode',
    note: 'провайдер «OpenAI Compatible»',
    verified: true,
    text: (c) => `Provider: OpenAI Compatible
Base URL: ${c.openai_url}
API Key: ${c.token}
Model: ${c.model}`,
  },
  {
    id: 'curl',
    name: 'Проверка через curl',
    note: 'быстрый тест из консоли',
    verified: true,
    text: (c) => `curl ${c.openai_url}/chat/completions \\
  -H "Authorization: Bearer ${c.token}" \\
  -H "Content-Type: application/json" \\
  -d '{"model":"${c.model}","messages":[{"role":"user","content":"Привет"}]}'`,
  },
];

// Клиенты без явного протокола работают через OpenAI-совместимый эндпоинт.
CONNECT_CLIENTS.forEach((cl) => { if (!cl.proto) cl.proto = 'openai'; });

const CONNECT_PROTO_NAMES = { openai: 'OpenAI Chat Completions', responses: 'OpenAI Responses', anthropic: 'Anthropic', gemini: 'Gemini' };

function connectBadge(ok) {
  return ok
    ? '<span class="badge ok">Проверено</span>'
    : '<span class="badge">Не проверено</span>';
}

// connectTokens — токены, которые можно выбрать: включённые и не отозванные.
function connectTokens() {
  const all = (state.connectData && state.connectData.tokens) || [];
  return all.filter((t) => t.enabled && !t.revoked_at);
}

// splitAddr разбирает адрес слушателя на хост и порт, включая вид [::1]:47831.
function splitAddr(addr) {
  const v6 = /^\[(.*)\]:(\d+)$/.exec(addr);
  if (v6) return { host: v6[1], port: v6[2] };
  const i = addr.lastIndexOf(':');
  if (i < 0) return null;
  return { host: addr.slice(0, i), port: addr.slice(i + 1) };
}

// connectAddrs — адреса включённых gateway-слушателей. 0.0.0.0 и :: заменяем на
// 127.0.0.1: клиент обычно на этой же машине, а из сети подойдёт адрес сервера.
function connectAddrs() {
  const list = ((state.connectData && state.connectData.listeners) || [])
    .filter((l) => !l.disabled && l.kind === 'gateway');
  const out = [];
  list.forEach((l) => {
    const addr = String(l.addr || '').trim();
    const parts = addr && splitAddr(addr);
    if (!parts) return;
    const anyHost = parts.host === '0.0.0.0' || parts.host === '::' || parts.host === '';
    // Слушатель на всех интерфейсах: из сети клиент идёт по имени машины, а не по 127.0.0.1.
    const lanHost = (state.connect && state.connect.host) || '127.0.0.1';
    // Схему берём у слушателя: на HTTPS-порту сниппет с http:// не заработает.
    const scheme = l.cert_file && l.key_file ? 'https' : 'http';
    const host = anyHost ? lanHost : parts.host;
    const value = scheme + '://' + (host.includes(':') ? '[' + host + ']' : host) + ':' + parts.port;
    if (out.some((a) => a.value === value)) return;
    out.push({ value, bindAddress: addr, label: (anyHost ? addr + ' — из локальной сети' : addr) + (scheme === 'https' ? ' (https)' : '') });
  });
  if (!out.length && state.connect && state.connect.base_url) {
    out.push({ value: state.connect.base_url, label: state.connect.base_url });
  }
  return out;
}

// connectTokenValue возвращает подставляемое значение токена: расшифрованное,
// префикс (если значение не сохранено) или плейсхолдер.
function connectTokenValue() {
  const t = connectTokens().find((x) => String(x.id) === String(state.connectSel.tokenId));
  if (!t) return '<токен nr_...>';
  if (state.connectSecrets[t.id]) return state.connectSecrets[t.id];
  return t.secret_available ? '<токен nr_...>' : '<токен ' + t.prefix + '…>';
}

function connectCtx() {
  const addrs = connectAddrs();
  const addr = addrs.find((a) => a.value === state.connectSel.addr) || addrs[0];
  const base = (addr && addr.value) || (state.connect && state.connect.base_url) || 'http://127.0.0.1:47831';
  return {
    base_url: base,
    openai_url: base + '/v1',
    anthropic_url: base,
    gemini_url: base,
    model: (state.connect && state.connect.model) || 'naparnik',
    token: connectTokenValue(),
  };
}

// revealConnectToken расшифровывает значение токена один раз и запоминает его.
async function revealConnectToken(id) {
  if (!id || Object.prototype.hasOwnProperty.call(state.connectSecrets, id)) return;
  state.connectSecrets[id] = '';
  try {
    const res = await api('/api/tokens/' + id + '/reveal', { method: 'POST' });
    state.connectSecrets[id] = res.token || '';
  } catch (_) { /* значение недоступно — останется плейсхолдер */ }
}

function pickConnectClient(id) {
  state.connectSel.client = id;
  const main = document.getElementById('main');
  if (main) paintConnect(main);
}

// connectChanged вызывается селекторами мастера через data-onchange.
async function connectChanged() {
  const tEl = document.getElementById('cc_token');
  const aEl = document.getElementById('cc_addr');
  if (tEl) state.connectSel.tokenId = tEl.dataset.value;
  if (aEl) state.connectSel.addr = aEl.dataset.value;
  await revealConnectToken(state.connectSel.tokenId);
  const main = document.getElementById('main');
  if (main && state.view === 'connect') paintConnect(main);
}

// copyConnect копирует инструкцию выбранного клиента с токеном и адресом.
function copyConnect() {
  const cl = CONNECT_CLIENTS.find((x) => x.id === state.connectSel.client);
  if (cl) copy(cl.text(connectCtx()));
}

async function checkConnect(button) {
  const { client, tokenId, addr } = state.connectSel;
  const selected = connectAddrs().find((a) => a.value === addr);
  const profile = CONNECT_CLIENTS.find((cl) => cl.id === client);
  const result = document.getElementById('connect-check-result');
  if (!selected?.bindAddress || !tokenId || !profile || !result) return;
  button.disabled = true;
  result.hidden = false;
  result.textContent = 'Проверяем порт, токен и доступ к API…';
  try {
    const { checks } = await api('/api/connect/check', {
      method: 'POST',
      body: { listener_address: selected.bindAddress, token_id: Number(tokenId), protocol: profile.proto },
    });
    const current = state.connectSel;
    if (!result.isConnected || current.client !== client || current.tokenId !== tokenId || current.addr !== addr) return;
    const labels = { listener: 'Порт шлюза', token: 'Токен и протокол', upstream: 'API Напарника' };
    const statuses = { ok: ['ok', 'Готово'], warning: ['warn', 'Внимание'], error: ['crit', 'Ошибка'], skip: ['', 'Пропущено'] };
    const healthURL = selected.value + '/healthz';
    const command = /^https?:\/\/[\w.:[\]-]+\/healthz$/i.test(healthURL)
      ? `curl -fsS --connect-timeout 5 --max-time 10 "${healthURL}"` : '';
    result.innerHTML = `<ul class="connect-check-list">${checks.map((check) => {
      const [style, label] = statuses[check.status] || statuses.skip;
      return `<li><div class="row"><strong>${esc(labels[check.stage] || check.stage)}</strong><span class="badge ${style}">${label}</span></div>
        <p class="muted small">${esc(check.message)}</p>
        ${check.detail ? `<details class="connect-check-detail small"><summary>Подробнее</summary><p class="muted">${esc(check.detail)}</p></details>` : ''}</li>`;
    }).join('')}</ul>
      ${command ? `<p class="muted small">Для проверки сети и HTTPS запустите команду на компьютере с IDE. В Windows PowerShell используйте <code>curl.exe</code>.</p>
      <div class="row connect-check-command"><code>${esc(command)}</code>
        ${iconBtn('copy', 'Копировать команду', 'copyConnectCheckCommand(this)')}</div>`
      : `<p class="muted small">Для проверки сети и HTTPS откройте на компьютере с IDE <code>${esc(healthURL)}</code>.</p>`}`;
  } catch (err) {
    if (result.isConnected) result.textContent = 'Ошибка проверки: ' + err.message;
  } finally {
    button.disabled = false;
  }
}

function copyConnectCheckCommand(button) {
  copy(button.parentElement.querySelector('code').textContent);
}

async function renderConnect(main, revision) {
  const [connect, tokens, listeners] = await Promise.all([
    api('/api/connect'), api('/api/tokens'), api('/api/listeners'),
  ]);
  if (revision !== state.viewRevision) return;
  state.connect = connect;
  state.connectData = { tokens, listeners };

  const sel = state.connectSel;
  if (!CONNECT_CLIENTS.some((cl) => cl.id === sel.client)) sel.client = CONNECT_CLIENTS[0].id;
  const list = connectTokens();
  if (!list.some((t) => String(t.id) === String(sel.tokenId))) {
    sel.tokenId = list.length ? String(list[0].id) : null;
  }
  await revealConnectToken(sel.tokenId);
  if (revision !== state.viewRevision) return;
  const addrs = connectAddrs();
  if (!addrs.some((a) => a.value === sel.addr)) sel.addr = addrs.length ? addrs[0].value : null;
  paintConnect(main);
}

function paintConnect(main) {
  const sel = state.connectSel;
  const cl = CONNECT_CLIENTS.find((x) => x.id === sel.client) || CONNECT_CLIENTS[0];
  const tokens = connectTokens();
  const addrs = connectAddrs();

  const tokenOpts = tokens.length
    ? tokens.map((t) => ({
      value: String(t.id),
      label: t.name + ' — ' + t.prefix + (t.provider ? ' · ' + (CONNECT_PROTO_NAMES[t.provider] || t.provider) : ''),
    }))
    : [{ value: '', label: 'токенов нет' }];
  const addrOpts = addrs.length ? addrs : [{ value: '', label: 'слушателей нет' }];

  const token = tokens.find((t) => String(t.id) === String(sel.tokenId));
  const warnings = [];
  if (!tokens.length) {
    warnings.push(`<div class="row muted small"><span>Токенов пока нет. В инструкции останется плейсхолдер.</span>${iconBtn('plus', 'Выпустить токен', "go('tokens')")}</div>`);
  } else if (token && !token.secret_available) {
    warnings.push(`<p class="muted small">У токена «${esc(token.name)}» значение не сохранено — вставьте его из диалога выпуска.</p>`);
  }
  const proto = token && token.provider;
  if (proto && proto !== cl.proto) {
    warnings.push(`<p class="small" style="color:var(--warn)">Токен ограничен протоколом «${esc(CONNECT_PROTO_NAMES[proto] || proto)}», а ${esc(cl.name)} работает через ${esc(CONNECT_PROTO_NAMES[cl.proto])}. Возьмите токен без ограничения или с нужным протоколом.</p>`);
  }

  main.innerHTML = `
    <header class="row page-heading"><h1>Подключение</h1></header>
    <div class="console-connect">
    <nav class="card console-panel console-clients" aria-label="Клиенты">
      ${CONNECT_CLIENTS.map((x) => consoleChoiceButton(x, x.id === cl.id, 'pickConnectClient')).join('')}
    </nav>
    <section class="card console-panel settings-section">
      <div class="card-head">
        <h2>${esc(cl.name)} ${connectBadge(cl.verified)}</h2>
        <span class="spacer"></span>
        <button type="button" class="btn ghost" onclick="copyConnect()">Копировать инструкцию</button>
      </div>
      <p class="muted small">${esc(cl.note)}</p>
      <div class="grid cols2">
        <label>Токен${ddHTML('cc_token', tokenOpts, sel.tokenId == null ? '' : String(sel.tokenId), '', 'data-onchange="connectChanged"')}</label>
        <label>Подключение${ddHTML('cc_addr', addrOpts, sel.addr || '', '', 'data-onchange="connectChanged"')}</label>
      </div>
      ${warnings.join('')}
      <div class="row connect-check-actions">
        <button type="button" class="btn primary" onclick="checkConnect(this)"
          ${token && addrs.some((a) => a.value === sel.addr && a.bindAddress) ? '' : 'disabled'}>Проверить подключение</button>
        <span class="muted small">Без генерации ответа</span>
      </div>
      <div id="connect-check-result" class="connect-check-result small" role="status" hidden></div>
      <pre class="console-snippet">${esc(cl.text(connectCtx()))}</pre>
    </section>
    </div>`;
}

/* ---------- старт ---------- */

boot();
setInterval(() => {
  if (state.authenticated && state.view === 'overview') {
    const main = document.getElementById('main');
    if (main && !main.contains(document.activeElement) && !document.querySelector('.modal-backdrop')) {
      renderOverview(main).catch(() => {});
    }
  }
}, 30000);
