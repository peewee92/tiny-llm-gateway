'use strict';
const byId = id => document.getElementById(id);
let token = '', abort = null, list = '', cursor = '';
let currentPurpose = new URLSearchParams(location.search).get('purpose') === 'joblens' ? 'joblens' : 'demo';
const command = 'curl /v1/chat/completions -H "Authorization: Bearer YOUR_VIRTUAL_KEY" -H "Content-Type: application/json" -d \'{"model":"mock-model","messages":[{"role":"user","content":"Hello"}]}\'';
const status = message => { byId('status').textContent = message; };
const render = (id, value) => { byId(id).textContent = typeof value === 'string' ? value : JSON.stringify(value, null, 2); };
const call = (path, opts = {}) => fetch(path, {
  ...opts, cache: 'no-store', headers: {'Authorization': 'Bearer ' + token, ...(opts.headers || {})}
});
function applyBalanceHeader(response) {
  const raw = response.headers.get('X-Credits-Remaining');
  if (raw !== null && /^\d+$/.test(raw)) {
    render('balance', raw);
    return true;
  }
  return false;
}
function formatRetryHint(response, data) {
  const reason = data?.error?.details?.reason;
  const retryAfter = response.headers.get('Retry-After');
  const parts = [];
  if (reason) parts.push(`原因 ${reason}`);
  if (retryAfter !== null && /^\d+$/.test(retryAfter)) parts.push(`建议 ${retryAfter} 秒后重试`);
  return parts.length ? ' · ' + parts.join(' · ') : '';
}
async function checked(response) {
  const data = await response.json();
  applyBalanceHeader(response);
  if (!response.ok) {
    throw new Error(`${response.status} · ${data.error?.code || 'request_failed'}${formatRetryHint(response, data)}`);
  }
  return data;
}
async function refreshBalance() {
  const data = await checked(await call('/v1/credits/balance'));
  render('balance', String(data.credit_balance));
  return data;
}
async function loadSummary() {
  // Summary is strictly manual and never cached; failures must not alter chat response output.
  const response = await call('/v1/usage/summary');
  const data = await response.json();
  applyBalanceHeader(response);
  if (!response.ok) {
    const msg = `汇总查询失败：${response.status} · ${data.error?.code || 'request_failed'}${formatRetryHint(response, data)}`;
    render('records', msg);
    status(msg);
    return;
  }
  render('balance', String(data.credit_balance));
  render('records', data);
  status('已更新近 30 天用量汇总。');
}
function setPurposeControls(isJobLens) {
  ['failover', 'quota', 'stream'].forEach(id => {
    const el = byId(id);
    if (el) el.disabled = isJobLens;
  });
}
async function session(quota = false, purpose = currentPurpose) {
  const targetPurpose = quota ? 'demo' : purpose;
  const query = new URLSearchParams();
  if (quota) query.set('scenario', 'quota');
  if (targetPurpose === 'joblens') query.set('purpose', 'joblens');
  const qs = query.toString();
  const info = await checked(await fetch('/v1/demo/session' + (qs ? '?' + qs : ''), {
    method: 'POST', headers: {'X-Demo-Session': '1'}, cache: 'no-store'
  }));
  token = info.token;
  currentPurpose = info.purpose === 'joblens' ? 'joblens' : 'demo';
  byId('expires').textContent = `到期：${new Date(info.expires_at).toLocaleTimeString()}`;
  render('mode', currentPurpose === 'joblens' ? '模拟 · JobLens 单次授权' : (quota ? '模拟 · 零日额度' : '模拟'));
  setPurposeControls(currentPurpose === 'joblens');
  render('records', '');
  list = cursor = '';
  byId('next').disabled = true;
  await refreshBalance();
}
async function sse(response) {
  const reader = response.body.pipeThrough(new TextDecoderStream()).getReader();
  let pending = '', text = '', done = false;
  try {
    while (true) {
      const frame = await reader.read();
      if (frame.done) break;
      pending += frame.value;
      let end;
      while ((end = pending.indexOf('\n\n')) >= 0) {
        const line = pending.slice(0, end);
        pending = pending.slice(end + 2);
        if (!line.startsWith('data: ')) continue;
        const data = line.slice(6);
        if (data === '[DONE]') { done = true; break; }
        text += JSON.parse(data).choices?.[0]?.delta?.content || '';
        render('response', text);
      }
      if (done) break;
    }
    if (!done) throw new Error('流提前结束；请查看流水确认退款。');
  } finally { await reader.cancel(); }
}
async function chat({stream = false, scenario = '', text = byId('prompt').value, quiet = false} = {}) {
  const controller = new AbortController();
  abort = controller;
  byId('stop').disabled = !stream;
  const response = await call('/v1/chat/completions', {
    method: 'POST', signal: controller.signal,
    headers: {'Content-Type': 'application/json', ...(scenario ? {'X-Mock-Scenario': scenario} : {})},
    body: JSON.stringify({model: 'mock-model', stream, messages: [{role: 'user', content: text}]})
  });
  const gotBalance = applyBalanceHeader(response);
  const meta = `HTTP ${response.status} · ${response.headers.get('X-Gateway-Upstream') || 'none'} · 尝试 ${response.headers.get('X-Gateway-Attempts') || '0'} 次`;
  if (stream && response.ok) {
    await sse(response);
    status(meta);
    return {status: response.status, gotBalance: false};
  }
  const data = await response.json();
  if (!quiet || !response.ok) {
    render('response', data.choices?.[0]?.message?.content || data);
    status(meta + (data.error ? ' · ' + data.error.code + formatRetryHint(response, data) : ''));
  }
  return {status: response.status, gotBalance};
}
async function page(path, after = '') {
  const response = await call(path + '?limit=5' + (after ? '&cursor=' + encodeURIComponent(after) : ''));
  const gotBalance = applyBalanceHeader(response);
  const data = await checked(response);
  list = path; cursor = data.next_cursor;
  byId('next').disabled = !cursor;
  render('records', data);
  if (!gotBalance && token) await refreshBalance().catch(() => {});
}
async function action(work, update = true) {
  const controls = [...document.querySelectorAll('button:not(#stop)')];
  const previous = controls.map(b => b.disabled);
  controls.forEach(b => { b.disabled = true; });
  try {
    const res = await work();
    if (update && token && !res?.gotBalance) await refreshBalance();
  } catch (err) {
    if (err.name === 'AbortError') {
      status('已停止生成。积分更新后可在流水中查看退款。');
      await refreshBalance().catch(() => {});
    } else status(err.message);
  } finally {
    abort = null;
    byId('stop').disabled = true;
    controls.forEach((b, i) => { b.disabled = previous[i]; });
    setPurposeControls(currentPurpose === 'joblens');
    byId('next').disabled = !cursor;
  }
}
const on = (id, fn, update = true) => { byId(id).onclick = () => action(fn, update); };
on('send', () => chat());
on('stream', () => chat({stream: true, scenario: 'slow_stream'}));
byId('stop').onclick = () => abort?.abort();
on('failover', () => chat({scenario: 'primary_429'}));
on('blocked', () => chat({text: 'forbidden_secret'}));
on('limit', async () => {
  let last = null;
  for (let i = 0; i < 7; i++) {
    last = await chat({quiet: true});
    if (last.status === 429) return last;
  }
  return last;
});
on('quota', async () => { await session(true, 'demo'); return chat(); });
on('reset', async () => { await session(false, currentPurpose); status(currentPurpose === 'joblens' ? '已重置 JobLens 单次会话。' : '已新建独立会话。'); }, false);
on('reset-joblens', async () => { await session(false, 'joblens'); status('已新建 JobLens 单次授权会话（禁用主备切换与零配额降级）。'); }, false);
on('requests', () => page('/v1/requests'), false);
on('ledger', () => page('/v1/credits/ledger'), false);
on('next', () => page(list, cursor), false);
on('summary', () => loadSummary(), false);
on('copy', async () => {
  const sample = command.replace('curl /', 'curl ' + location.origin + '/');
  render('records', sample);
  if (navigator.clipboard) await navigator.clipboard.writeText(sample).catch(() => {});
  status('已显示 curl 示例，不包含会话密钥。');
}, false);
action(async () => { await session(); status('会话已就绪。'); }, false);
