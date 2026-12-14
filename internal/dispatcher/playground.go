package dispatcher

import "net/http"

func servePlayground(w http.ResponseWriter, _ *http.Request) {
	w.Header().Set("Content-Type", "text/html; charset=utf-8")
	_, _ = w.Write([]byte(playgroundHTML))
}

const playgroundHTML = `<!DOCTYPE html>
<html lang="en">
<head>
<meta charset="utf-8" />
<meta name="viewport" content="width=device-width,initial-scale=1" />
<title>Webhook & Job Dispatcher · Live Console</title>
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
  input, textarea { width:100%; background:#0b1220; border:1px solid var(--border); color:var(--text); border-radius:8px; padding:9px 11px; font-family:ui-monospace,SFMono-Regular,Menlo,monospace; font-size:0.82rem; }
  .row { display:flex; gap:8px; margin-top:12px; flex-wrap:wrap; }
  button { cursor:pointer; border:none; border-radius:8px; padding:9px 14px; font-weight:600; font-size:0.82rem; background:var(--accent); color:#04121b; }
  button.sec { background:#1f2937; color:var(--text); }
  button.warn { background:var(--warn); color:#111827; }
  pre { background:#060911; border:1px solid var(--border); border-radius:8px; padding:12px; overflow:auto; max-height:240px; font-size:0.78rem; margin:10px 0 0; }
  .badge { display:inline-block; padding:2px 8px; border-radius:999px; font-size:0.72rem; font-weight:600; }
  .closed { background:#064e3b; color:#6ee7b7; }
  .open { background:#7f1d1d; color:#fca5a5; }
  .half_open { background:#78350f; color:#fcd34d; }
  table { width:100%; border-collapse:collapse; font-size:0.8rem; }
  th, td { text-align:left; padding:8px 6px; border-bottom:1px solid var(--border); }
  th { color:var(--muted); font-weight:600; }
</style>
</head>
<body>
<div class="wrap">
  <header>
    <h1>⚡ Go Webhook &amp; Job Dispatcher <span class="pill">Worker Pool · HMAC · Circuit Breaker · DLQ</span></h1>
    <div class="row" style="margin:0">
      <a href="/metrics" target="_blank"><button class="sec">/metrics (Prometheus)</button></a>
      <a href="/healthz" target="_blank"><button class="sec">/healthz</button></a>
    </div>
  </header>

  <div class="grid">
    <div class="stat"><div class="label">Ingested</div><div class="val" id="s-ingested">0</div></div>
    <div class="stat"><div class="label">Delivered OK</div><div class="val" style="color:var(--ok)" id="s-ok">0</div></div>
    <div class="stat"><div class="label">Retries</div><div class="val" style="color:var(--warn)" id="s-retry">0</div></div>
    <div class="stat"><div class="label">Queue Depth</div><div class="val" id="s-queue">0</div></div>
    <div class="stat"><div class="label">Dead-Letter Queue</div><div class="val" style="color:var(--err)" id="s-dlq">0</div></div>
    <div class="stat"><div class="label">Breaker Trips</div><div class="val" id="s-trips">0</div></div>
  </div>

  <div class="panels">
    <div class="card">
      <h2>1. Dispatch Signed Webhook Event</h2>
      <label>Event Type</label>
      <input id="ev-type" value="invoice.paid" />
      <label>Target Webhook URL</label>
      <input id="ev-url" value="http://localhost:9091/webhooks" />
      <label>JSON Payload</label>
      <textarea id="ev-payload" rows="4">{"customer_id":"cus_991","amount_cents":4900,"currency":"usd"}</textarea>
      <div class="row">
        <button onclick="sendOne()">Send Signed Event</button>
        <button class="sec" onclick="sendBurst(50)">Burst 50 Events</button>
        <button class="warn" onclick="testDeadTarget()">Simulate Failing Target</button>
      </div>
      <pre id="out">Ready to dispatch events...</pre>
    </div>

    <div class="card">
      <h2>2. Circuit Breakers &amp; Dead-Letter Queue</h2>
      <div style="margin-bottom:14px">
        <strong style="font-size:.82rem;color:var(--muted)">ACTIVE DESTINATION BREAKERS</strong>
        <div id="breakers" style="margin-top:8px;font-size:.82rem;color:var(--muted)">No destinations tracked yet.</div>
      </div>
      <div style="display:flex;justify-content:space-between;align-items:center;margin-top:16px">
        <strong style="font-size:.82rem;color:var(--muted)">DEAD-LETTER QUEUE (LATEST)</strong>
        <button class="sec" style="padding:5px 10px;font-size:.75rem" onclick="replayAll()">Replay All DLQ</button>
      </div>
      <table>
        <thead><tr><th>Job ID</th><th>Target</th><th>Reason</th><th></th></tr></thead>
        <tbody id="dlq-body"><tr><td colspan="4" style="color:var(--muted)">DLQ is empty.</td></tr></tbody>
      </table>
    </div>
  </div>
</div>
<script>
async function refresh() {
  try {
    const [statsRes, dlqRes] = await Promise.all([fetch('/v1/stats'), fetch('/v1/dlq?limit=8')]);
    const s = await statsRes.json();
    document.getElementById('s-ingested').textContent = s.ingested_total;
    document.getElementById('s-ok').textContent = s.delivered_ok_total;
    document.getElementById('s-retry').textContent = s.retried_total;
    document.getElementById('s-queue').textContent = s.queue_depth + '/' + s.queue_capacity;
    document.getElementById('s-dlq').textContent = s.dlq_size;
    document.getElementById('s-trips').textContent = s.breaker_trips_total;

    const bEl = document.getElementById('breakers');
    if (!s.breakers || s.breakers.length === 0) {
      bEl.textContent = 'No destinations tracked yet.';
    } else {
      bEl.innerHTML = s.breakers.map(b =>
        '<div style="display:flex;justify-content:space-between;padding:5px 0;border-bottom:1px solid #1f2937">' +
        '<span>' + b.target + '</span>' +
        '<span class="badge ' + b.state + '">' + b.state.toUpperCase() + ' (trips:' + b.total_trips + ')</span></div>'
      ).join('');
    }

    const d = await dlqRes.json();
    const tbody = document.getElementById('dlq-body');
    if (!d.entries || d.entries.length === 0) {
      tbody.innerHTML = '<tr><td colspan="4" style="color:var(--muted)">DLQ is empty.</td></tr>';
    } else {
      tbody.innerHTML = d.entries.map(e =>
        '<tr><td>' + e.job.id + '</td><td>' + e.job.target_url + '</td><td>' + e.reason +
        '</td><td><button class="sec" style="padding:3px 8px;font-size:.72rem" onclick="replayOne(\'' + e.job.id + '\')">Replay</button></td></tr>'
      ).join('');
    }
  } catch (err) {}
}

async function sendOne() {
  const res = await fetch('/v1/events', {
    method:'POST',
    headers:{'Content-Type':'application/json'},
    body: JSON.stringify({
      event_type: document.getElementById('ev-type').value,
      target_url: document.getElementById('ev-url').value,
      payload: JSON.parse(document.getElementById('ev-payload').value || '{}')
    })
  });
  document.getElementById('out').textContent = JSON.stringify(await res.json(), null, 2);
  refresh();
}

async function sendBurst(n) {
  const batch = Array.from({length: n}, (_, i) => ({
    event_type: document.getElementById('ev-type').value,
    target_url: document.getElementById('ev-url').value,
    payload: {seq: i + 1, burst: true}
  }));
  const res = await fetch('/v1/events/batch', {
    method:'POST', headers:{'Content-Type':'application/json'}, body: JSON.stringify(batch)
  });
  document.getElementById('out').textContent = JSON.stringify(await res.json(), null, 2);
  refresh();
}

async function testDeadTarget() {
  document.getElementById('ev-url').value = 'http://127.0.0.1:59999/down';
  await sendBurst(6);
}

async function replayOne(id) {
  await fetch('/v1/dlq/' + id + '/replay', {method:'POST'});
  refresh();
}

async function replayAll() {
  const res = await fetch('/v1/dlq/replay-all', {method:'POST'});
  document.getElementById('out').textContent = JSON.stringify(await res.json(), null, 2);
  refresh();
}

refresh();
setInterval(refresh, 1500);
</script>
</body>
</html>`
