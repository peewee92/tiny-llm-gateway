'use strict';
const byId = id => document.getElementById(id);
let token = '', abort = null, list = '', cursor = '';
const command = 'curl /v1/chat/completions -H "Authorization: Bearer YOUR_VIRTUAL_KEY" -H "Content-Type: application/json" -d \'{"model":"mock-model","messages":[{"role":"user","content":"Hello"}]}\'';
const status = message => { byId('status').textContent = message; };
const render = (id, value) => { byId(id).textContent = typeof value === 'string' ? value : JSON.stringify(value, null, 2); };
const call = (path, opts = {}) => fetch(path, {
  ...opts, cache: 'no-store', headers: {'Authorization': 'Bearer ' + token, ...(opts.headers || {})}
});
async function checked(response) {
  const data = await response.json();
  if (!response.ok) throw new Error(`${response.status} · ${data.error?.code || 'request_failed'}`);
  return data;
}
async function refresh(show = false) {
  const report = await checked(await call('/v1/usage/summary'));
  render('balance', String(report.credit_balance));
  if (show) render('records', report);
}
async function session(quota = false) {
  const info = await checked(await fetch('/v1/demo/session' + (quota ? '?scenario=quota' : ''), {
    method: 'POST', headers: {'X-Demo-Session': '1'}, cache: 'no-store'
  }));
  token = info.token;
  byId('expires').textContent = `到期：${new Date(info.expires_at).toLocaleTimeString()}`;
  render('mode', quota ? '模拟 · 零日额度' : '模拟');
  render('records', '');
  list = cursor = '';
  byId('next').disabled = true;
  await refresh();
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
  const meta = `HTTP ${response.status} · ${response.headers.get('X-Gateway-Upstream') || 'none'} · 尝试 ${response.headers.get('X-Gateway-Attempts') || '0'} 次`;
  if (stream && response.ok) { await sse(response); status(meta); }
  else {
    const data = await response.json();
    if (!quiet || !response.ok) {
      render('response', data.choices?.[0]?.message?.content || data);
      status(meta + (data.error ? ' · ' + data.error.code : ''));
    }
  }
  return response.status;
}
async function page(path, after = '') {
  const data = await checked(await call(path + '?limit=5' + (after ? '&cursor=' + encodeURIComponent(after) : '')));
  list = path; cursor = data.next_cursor;
  byId('next').disabled = !cursor;
  render('records', data);
}
async function action(work, update = true) {
  const controls = [...document.querySelectorAll('button:not(#stop)')];
  const previous = controls.map(b => b.disabled);
  controls.forEach(b => { b.disabled = true; });
  try {
    await work();
    if (update && token) await refresh();
  } catch (err) {
    if (err.name === 'AbortError') {
      status('已停止生成。积分更新后可在流水中查看退款。');
      await refresh().catch(() => {});
    } else status(err.message);
  } finally {
    abort = null;
    byId('stop').disabled = true;
    controls.forEach((b, i) => { b.disabled = previous[i]; });
    byId('next').disabled = !cursor;
  }
}
const on = (id, fn, update = true) => { byId(id).onclick = () => action(fn, update); };
on('send', () => chat());
on('stream', () => chat({stream: true, scenario: 'slow_stream'}));
byId('stop').onclick = () => abort?.abort();
on('failover', () => chat({scenario: 'primary_429'}));
on('blocked', () => chat({text:'forbidden_secret'}));
on('limit', async () => { for (let i = 0; i < 7; i++) if (await chat({quiet: true}) === 429) return; });
on('quota', async () => { await session(true); await chat(); });
on('reset', async () => { await session(); status('已新建独立会话。'); }, false);
on('requests', () => page('/v1/requests'), false);
on('ledger', () => page('/v1/credits/ledger'), false);
on('next', () => page(list, cursor), false);
on('summary', () => refresh(true), false);
on('copy', async () => {
  const sample = command.replace('curl /', 'curl ' + location.origin + '/');
  render('records', sample);
  if (navigator.clipboard) await navigator.clipboard.writeText(sample).catch(() => {});
  status('已显示 curl 示例，不包含会话密钥。');
}, false);
action(async () => { await session(); status('会话已就绪。'); }, false);
