(() => {
  'use strict';

  const byId = id => document.getElementById(id);
  const shell = byId('login-shell');
  const workspace = byId('airpc-app');
  const strings = {
    en: {
      portal: 'Operations portal', operations: 'Customer operations', pipeline: 'Pipeline', centre: 'Control Centre',
      access: 'Portal access', loginTitle: 'Sign in to AIRPC', username: 'Username', password: 'Password',
      signin: 'Sign in', signing: 'Signing in…', checking: 'Checking your session…',
      signedOut: 'You’ve signed out.', expired: 'Your session expired. Sign in again.',
      invalid: 'Check your username and password and try again.', forbidden: 'This account cannot access the workspace.',
      busy: 'Too many attempts. Wait a moment before trying again.',
      unavailable: 'The sign-in service is temporarily unavailable. Try again shortly.',
      network: 'Unable to reach the portal. Check your connection and try again.', failed: 'The portal could not complete the request. Try again.',
      cookie: 'Your session could not be confirmed. Allow cookies for this site and try signing in again.',
      logoutFailed: 'Sign-out could not be confirmed. Try signing out again.',
      localFile: 'Open https://airpc.my after publishing to sign in and load the database.',
      languageSwitch: 'Switch to Simplified Chinese', dark: 'Dark mode', light: 'Light mode'
    },
    zh: {
      portal: '运营门户', operations: '客户运营', pipeline: '数据管道', centre: '控制中心',
      access: '门户入口', loginTitle: '登录 AIRPC', username: '用户名', password: '密码',
      signin: '登录', signing: '正在登录…', checking: '正在检查登录状态…',
      signedOut: '您已退出登录。', expired: '登录已过期，请重新登录。',
      invalid: '请检查用户名和密码，然后重试。', forbidden: '此账号无法访问工作区。',
      busy: '尝试次数过多，请稍后重试。', unavailable: '登录服务暂时不可用，请稍后重试。',
      network: '无法连接到门户，请检查网络连接后重试。', failed: '门户未能完成请求，请重试。',
      cookie: '无法确认您的登录状态。请允许此网站使用 Cookie，然后重新登录。',
      logoutFailed: '无法确认是否已退出，请再次点击退出登录。',
      localFile: '发布后，请打开 https://airpc.my 登录并加载数据库。',
      languageSwitch: '切换至英文', dark: '深色模式', light: '浅色模式'
    }
  };

  function preference(key, newValue) {
    try {
      if (newValue === undefined) return localStorage.getItem('airpc.' + key);
      localStorage.setItem('airpc.' + key, newValue);
    } catch { /* Preferences are optional. */ }
  }
  let language;
  let theme;
  function loadPreferences() {
    language = preference('language') === 'zh' ? 'zh' : 'en';
    theme = preference('theme');
    if (theme !== 'dark' && theme !== 'light') {
      theme = window.matchMedia('(prefers-color-scheme: dark)').matches ? 'dark' : 'light';
    }
  }
  let phase = '';
  let feedback = '';
  let error = false;
  let signedIn = false;
  let generation = 0;

  function render() {
    if (signedIn) return;
    const copy = strings[language];
    document.documentElement.lang = language === 'zh' ? 'zh-Hans' : 'en';
    document.documentElement.dataset.theme = theme;
    document.title = copy.access + ' · AIRPC';
    shell.querySelectorAll('[data-copy]').forEach(node => { node.textContent = copy[node.dataset.copy]; });
    byId('access').setAttribute('aria-label', copy.access);
    byId('language').textContent = language === 'en' ? '中文' : 'English';
    byId('language').lang = language === 'en' ? 'zh-Hans' : 'en';
    byId('language').setAttribute('aria-label', copy.languageSwitch);
    byId('theme').title = theme === 'dark' ? copy.light : copy.dark;
    byId('theme').setAttribute('aria-label', byId('theme').title);
    byId('submit-text').textContent = phase === 'signing' ? copy.signing : copy.signin;
    byId('submit').disabled = Boolean(phase);
    byId('message').classList.toggle('error', error);
    byId('message').textContent = copy[phase || feedback] || '';
  }

  byId('language').addEventListener('click', () => {
    language = language === 'en' ? 'zh' : 'en';
    preference('language', language);
    render();
  });
  byId('theme').addEventListener('click', () => {
    theme = theme === 'dark' ? 'light' : 'dark';
    preference('theme', theme);
    render();
  });

  class AuthError extends Error {
    constructor(key, status) { super(key); this.key = key; this.status = status; }
  }
  async function request(path, payload) {
    const controller = new AbortController();
    const timer = setTimeout(() => controller.abort(), 90000);
    const options = {
      credentials: 'same-origin', mode: 'same-origin', cache: 'no-store',
      redirect: 'error', signal: controller.signal
    };
    if (payload !== undefined) {
      options.method = 'POST';
      options.referrerPolicy = 'same-origin';
      options.headers = { 'Content-Type': 'application/json' };
      options.body = JSON.stringify(payload);
    }
    try {
      let response;
      try { response = await fetch(path, options); } catch { throw new AuthError('network'); }
      if (!response.ok) {
        const code = response.status;
        const key = { 401: 'invalid', 403: 'forbidden', 429: 'busy' }[code] || (code >= 500 ? 'unavailable' : 'failed');
        throw new AuthError(key, code);
      }
      if (path !== '/api/me') return;
      const user = await response.json();
      if (!user || !['operator', 'staff'].includes(user.role)) throw new AuthError('forbidden');
      if (typeof user.username !== 'string' || !user.username.trim()) throw new AuthError('failed');
      const identity = { username: user.username, role: user.role };
      if (user.role === 'staff') {
        if (typeof user.customerId !== 'string' || !user.customerId.trim()) throw new AuthError('forbidden');
        identity.customerId = user.customerId;
      }
      return identity;
    } finally { clearTimeout(timer); }
  }

  function showLogin(message = '', focus = false) {
    generation++;
    signedIn = false;
    phase = '';
    feedback = message;
    error = message === 'expired';
    window.AirpcWorkspace?.close();
    workspace.hidden = true;
    shell.hidden = false;
    byId('login').reset();
    loadPreferences();
    render();
    if (focus) byId('login-title').focus();
  }
  async function openWorkspace(identity, ticket) {
    if (ticket !== generation) return;
    signedIn = true;
    shell.hidden = true;
    workspace.hidden = false;
    byId('password').value = '';
    try {
      await window.AirpcWorkspace.open({
        identity,
        onExpired() { if (ticket === generation) showLogin('expired', true); },
        async onSignOut() {
          if (ticket !== generation) return;
          try { await request('/api/logout', {}); }
          catch (err) {
            if (err.status !== 401) {
              const currentLanguage = document.documentElement.lang.startsWith('zh') ? 'zh' : 'en';
              throw new Error(strings[currentLanguage].logoutFailed);
            }
          }
          if (ticket === generation) showLogin('signedOut', true);
        }
      });
    } catch (err) {
      if (ticket !== generation) return;
      showLogin(err.status === 401 ? 'expired' : 'failed', true);
      error = true;
      render();
    }
  }
  async function authenticate(withPassword) {
    if (location.protocol === 'file:') {
      byId('login').hidden = true;
      feedback = 'localFile';
      render();
      return;
    }
    if (phase || signedIn) return;
    const ticket = ++generation;
    phase = withPassword ? 'signing' : 'checking';
    feedback = '';
    error = false;
    render();
    try {
      if (withPassword) {
        await request('/api/login', { username: byId('username').value.trim(), password: byId('password').value });
        if (ticket !== generation) return;
        byId('password').value = '';
      }
      let identity;
      try { identity = await request('/api/me'); }
      catch (err) {
        if (withPassword && err.status === 401) throw new AuthError('cookie');
        throw err;
      }
      await openWorkspace(identity, ticket);
    } catch (err) {
      if (ticket !== generation) return;
      if (withPassword || err.status !== 401) {
        feedback = err.key || 'failed';
        error = true;
      }
    } finally {
      if (ticket === generation) {
        phase = '';
        render();
        if (feedback === 'invalid') byId('password').select();
      }
    }
  }
  byId('login').addEventListener('submit', event => {
    event.preventDefault();
    if (byId('login').reportValidity()) void authenticate(true);
  });
  window.addEventListener('pagehide', event => {
    if (event.persisted) showLogin();
  });
  window.addEventListener('pageshow', event => {
    if (event.persisted) { showLogin(); void authenticate(false); }
  });
  loadPreferences();
  void authenticate(false);
})();
