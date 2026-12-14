package gateway

import "net/http"

func serveGatewayPlayground(w http.ResponseWriter, _ *http.Request) {
	w.Header().Set("Content-Type", "text/html; charset=utf-8")
	_, _ = w.Write([]byte(gatewayPlaygroundHTML))
}

const gatewayPlaygroundHTML = `<!DOCTYPE html>
<html lang="en">
<head>
<meta charset="utf-8" />
<meta name="viewport" content="width=device-width,initial-scale=1" />
<title>API Gateway &amp; Rate-Limiter · Live Console</title>
<style>
  :root { --bg:#090d16; --card:#111827; --border:#1f2937; --accent:#00add8; --ok:#10b981; --warn:#f59e0b; --err:#ef4444; --text:#e5e7eb; --muted:#9ca3af; }
  * { box-sizing:border-box; }
  body { margin:0; font-family:Inter,ui-sans-serif,system-ui,-apple-system,sans-serif; background:var(--bg); color:var(--text); }
  .wrap { max-width:1100px; margin:0 auto; padding:24px; }
  header { display:flex; justify-content:space-between; align-items:center; flex-wrap:wrap; gap:12px; margin-bottom:24px; }
  h1 { margin:0; font-size:1.4rem; display:flex; align-items:center; gap:10px; }
  .pill { font-size:0.75rem; padding:4px 10px; border-radius:999px; background:#0f293a; color:#38bdf8; border:1px solid #164e63; }
  .grid { display:grid; grid-template-columns:repeat(auto-fit,minmax(170px,1fr)); gap:12px; margin-bottom:20px; }
  .stat { background:var(--card); border:1px solid var(--border); border-radius:12px; padding:14px 16px; }
  .stat .label { color:var(--muted); font-size:0.75rem; text-transform:uppercase; letter-spacing:.05em; }
  .stat .val { font-size:1.6rem; font-weight:700; margin-top:4px; font-variant-numeric:tabular-nums; }
  .panels { display:grid; grid-template-columns:1fr 1fr; gap:16px; }
  @media (max-width:850px){ .panels { grid-template-columns:1fr; } }
  .card { background:var(--card); border:1px solid var(--border); border-radius:12px; padding:18px; }
  .card h2 { margin:0 0 12px; font-size:1rem; }
  label { display:block; font-size:0.78rem; color:var(--muted); margin:10px 0 4px; }
  input, select { width:100%; background:#0b1220; border:1px solid var(--border); color:var(--text); border-radius:8px; padding:9px 11px; font-family:ui-monospace,SFMono-Regular,Menlo,monospace; font-size:0.82rem; }
  .row { display:flex; gap:8px; margin-top:12px; flex-wrap:wrap; }
  button { cursor:pointer; border:none; border-radius:8px; padding:9px 14px; font-weight:600; font-size:0.82rem; background:var(--accent); color:#04121b; }
  button.sec { background:#1f2937; color:var(--text); }
  pre { background:#060911; border:1px solid var(--border); border-radius:8px; padding:12px; overflow:auto; max-height:220px; font-size:0.78rem; margin:10px 0 0; }
  table { width:100%; border-collapse:collapse; font-size:0.8rem; }
  th, td { text-align:left; padding:8px 6px; border-bottom:1px solid var(--border); }
  th { color:var(--muted); font-weight:600; }
</style>
</head>
<body>
<div class="wrap">
  <header>
    <h1>🛡 Go API Gateway &amp; Reverse Proxy <span class="pill">Token Bucket · JWT HS256 · Singleflight Cache · Analytics</span></h1>
    <div class="row" style="margin:0">
      <a href="/metrics" target="_blank"><button class="sec">/metrics (Prometheus)</button></a>
      <a href="/healthz" target="_blank"><button class="sec">/healthz</button></a>
    </div>
  </header>

  <div class="grid">
    <div class="stat"><div class="label">Driver Mode</div><div class="val" id="g-mode">-</div></div>
    <div class="stat"><div class="label">Cache Entries</div><div class="val" id="g-entries">0</div></div>
    <div class="stat"><div class="label">Cache Hits</div><div class="val" style="color:var(--ok)" id="g-hits">0</div></div>
    <div class="stat"><div class="label">Cache Misses</div><div class="val" style="color:var(--warn)" id="g-misses">0</div></div>
  </div>

  <div class="panels">
    <div class="card">
      <h2>1. Mint JWT &amp; Test Proxy Caching / Rate Limiting</h2>
      <div style="display:grid;grid-template-columns:1fr 1fr;gap:8px">
        <div>
          <label>Client Subject (sub)</label>
          <input id="c-sub" value="acme_fintech" />
        </div>
        <div>
          <label>Plan Tier</label>
          <select id="c-tier">
            <option value="free">free (1x RPS)</option>
            <option value="pro" selected>pro (2x RPS)</option>
            <option value="enterprise">enterprise (5x RPS)</option>
          </select>
        </div>
      </div>
      <label>JWT Bearer Token</label>
      <input id="c-tok" placeholder="Click 'Mint JWT' or leave empty for anonymous" />
      <label>Proxied Upstream Path</label>
      <input id="c-path" value="/api/v1/rates" />
      <div class="row">
        <button class="sec" onclick="mintJWT()">Mint JWT</button>
        <button onclick="callProxy()">Send GET Request</button>
        <button class="sec" onclick="burstProxy(30)">Burst 30 Requests</button>
        <button class="sec" onclick="purgeCache()">Purge Cache</button>
      </div>
      <pre id="g-out">Ready to proxy requests...</pre>
    </div>

    <div class="card">
      <h2>2. Per-Client Usage Analytics</h2>
      <table>
        <thead><tr><th>Client</th><th>Tier</th><th>Reqs</th><th>429s</th><th>Cache Hit</th><th>Avg ms</th></tr></thead>
        <tbody id="analytics-body"><tr><td colspan="6" style="color:var(--muted)">No traffic recorded yet.</td></tr></tbody>
      </table>
    </div>
  </div>
</div>
<script>
async function refresh() {
  try {
    const res = await fetch('/_gateway/analytics');
    const d = await res.json();
    document.getElementById('g-mode').textContent = (d.mode || 'memory').toUpperCase();
    document.getElementById('g-entries').textContent = d.cache.entries;
    document.getElementById('g-hits').textContent = d.cache.hits;
    document.getElementById('g-misses').textContent = d.cache.misses;

    const tbody = document.getElementById('analytics-body');
    if (!d.clients || d.clients.length === 0) {
      tbody.innerHTML = '<tr><td colspan="6" style="color:var(--muted)">No traffic recorded yet.</td></tr>';
    } else {
      tbody.innerHTML = d.clients.map(c =>
        '<tr><td>' + c.client_id + '</td><td>' + c.tier + '</td><td>' + c.requests_total +
        '</td><td style="color:' + (c.rate_limited_429 > 0 ? '#ef4444' : '#9ca3af') + '">' + c.rate_limited_429 +
        '</td><td>' + c.cache_hits + '</td><td>' + c.avg_latency_ms.toFixed(2) + '</td></tr>'
      ).join('');
    }
  } catch (err) {}
}

async function mintJWT() {
  const res = await fetch('/_gateway/token', {
    method:'POST',
    headers:{'Content-Type':'application/json'},
    body: JSON.stringify({
      sub: document.getElementById('c-sub').value,
      tier: document.getElementById('c-tier').value
    })
  });
  const data = await res.json();
  document.getElementById('c-tok').value = data.token || '';
  document.getElementById('g-out').textContent = JSON.stringify(data, null, 2);
}

async function callProxy() {
  const tok = document.getElementById('c-tok').value.trim();
  const headers = tok ? {'Authorization': 'Bearer ' + tok} : {};
  const res = await fetch(document.getElementById('c-path').value, {headers});
  const body = await res.text();
  document.getElementById('g-out').textContent =
    'HTTP ' + res.status + ' | X-Cache: ' + res.headers.get('X-Cache') +
    ' | Remaining: ' + res.headers.get('X-RateLimit-Remaining') + '\n\n' + body;
  refresh();
}

async function burstProxy(n) {
  const tok = document.getElementById('c-tok').value.trim();
  const headers = tok ? {'Authorization': 'Bearer ' + tok} : {};
  const path = document.getElementById('c-path').value;
  const results = await Promise.all(Array.from({length:n}, () => fetch(path, {headers}).then(r => r.status)));
  const summary = results.reduce((acc, s) => { acc[s] = (acc[s] || 0) + 1; return acc; }, {});
  document.getElementById('g-out').textContent = 'Burst ' + n + ' status counts: ' + JSON.stringify(summary, null, 2);
  refresh();
}

async function purgeCache() {
  await fetch('/_gateway/cache/purge', {method:'POST'});
  refresh();
}

refresh();
setInterval(refresh, 1500);
</script>
</body>
</html>`
