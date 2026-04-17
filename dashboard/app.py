import json
import os
from datetime import datetime, timezone

import redis
from flask import Flask, Response, render_template_string

app = Flask(__name__)

REDIS_HOST = os.getenv("REDIS_HOST", "redis")
REDIS_PORT = int(os.getenv("REDIS_PORT", 6379))
PAGE_LIMIT = 20
REFRESH_INTERVAL = 2  # seconds

_redis_client = None


def get_redis() -> redis.Redis:
    global _redis_client
    if _redis_client is None:
        _redis_client = redis.Redis(host=REDIS_HOST, port=REDIS_PORT, decode_responses=True)
    return _redis_client


def fetch_flagged() -> list[dict]:
    """Return the top PAGE_LIMIT flagged transactions, highest probability first."""
    r = get_redis()
    raw = r.zrevrange("flagged_transactions", 0, PAGE_LIMIT - 1, withscores=True)
    rows = []
    for payload, score in raw:
        try:
            txn = json.loads(payload)
            txn["fraud_probability"] = score
            rows.append(txn)
        except (json.JSONDecodeError, TypeError):
            continue
    return rows


TEMPLATE = """<!DOCTYPE html>
<html lang="en">
<head>
  <meta charset="UTF-8" />
  <meta http-equiv="refresh" content="{{ refresh }}" />
  <meta name="viewport" content="width=device-width, initial-scale=1.0" />
  <title>Fraud Detection Dashboard</title>
  <style>
    *, *::before, *::after { box-sizing: border-box; margin: 0; padding: 0; }

    body {
      font-family: -apple-system, BlinkMacSystemFont, "Segoe UI", Roboto, sans-serif;
      background: #0f1117;
      color: #e2e8f0;
      min-height: 100vh;
      padding: 2rem;
    }

    header {
      display: flex;
      align-items: center;
      gap: 1rem;
      margin-bottom: 2rem;
    }

    .pulse {
      width: 12px;
      height: 12px;
      border-radius: 50%;
      background: #ef4444;
      box-shadow: 0 0 0 0 rgba(239, 68, 68, 0.7);
      animation: pulse 1.4s infinite;
      flex-shrink: 0;
    }
    @keyframes pulse {
      0%   { box-shadow: 0 0 0 0 rgba(239, 68, 68, 0.7); }
      70%  { box-shadow: 0 0 0 10px rgba(239, 68, 68, 0); }
      100% { box-shadow: 0 0 0 0 rgba(239, 68, 68, 0); }
    }

    h1 { font-size: 1.5rem; font-weight: 700; letter-spacing: -0.02em; }
    .subtitle { font-size: 0.85rem; color: #64748b; margin-left: auto; }

    .stats {
      display: flex;
      gap: 1.5rem;
      margin-bottom: 1.75rem;
      flex-wrap: wrap;
    }
    .stat-card {
      background: #1e2330;
      border: 1px solid #2d3448;
      border-radius: 10px;
      padding: 1rem 1.5rem;
      min-width: 160px;
    }
    .stat-card .label { font-size: 0.75rem; color: #64748b; text-transform: uppercase; letter-spacing: 0.06em; }
    .stat-card .value { font-size: 1.75rem; font-weight: 700; margin-top: 0.25rem; }
    .stat-card.danger  .value { color: #ef4444; }
    .stat-card.warn    .value { color: #f59e0b; }
    .stat-card.ok      .value { color: #22c55e; }
    .stat-card.neutral .value { color: #e2e8f0; }

    .table-wrap {
      background: #1e2330;
      border: 1px solid #2d3448;
      border-radius: 12px;
      overflow: hidden;
    }

    table { width: 100%; border-collapse: collapse; font-size: 0.9rem; }

    thead tr { background: #141720; }
    th {
      padding: 0.85rem 1.25rem;
      text-align: left;
      font-size: 0.72rem;
      font-weight: 600;
      text-transform: uppercase;
      letter-spacing: 0.07em;
      color: #64748b;
      border-bottom: 1px solid #2d3448;
    }

    tbody tr {
      border-bottom: 1px solid #252b3b;
      transition: background 0.15s;
    }
    tbody tr:last-child { border-bottom: none; }
    tbody tr:hover { background: #252b3b; }

    td { padding: 0.85rem 1.25rem; vertical-align: middle; }

    .card-id { font-family: monospace; font-size: 0.85rem; color: #94a3b8; }
    .txn-id  { font-family: monospace; font-size: 0.78rem; color: #475569; }

    .amount { font-weight: 600; }
    .amount.high { color: #ef4444; }
    .amount.mid  { color: #f59e0b; }
    .amount.low  { color: #e2e8f0; }

    .prob-bar-wrap { display: flex; align-items: center; gap: 0.6rem; }
    .prob-bar-bg {
      flex: 1;
      height: 6px;
      border-radius: 999px;
      background: #2d3448;
      overflow: hidden;
      max-width: 120px;
    }
    .prob-bar-fill {
      height: 100%;
      border-radius: 999px;
      background: linear-gradient(90deg, #f59e0b, #ef4444);
    }
    .prob-val { font-weight: 600; font-size: 0.85rem; min-width: 3.5rem; text-align: right; }
    .prob-val.critical { color: #ef4444; }
    .prob-val.high     { color: #f97316; }
    .prob-val.mid      { color: #f59e0b; }

    .badge {
      display: inline-block;
      padding: 0.2rem 0.6rem;
      border-radius: 999px;
      font-size: 0.7rem;
      font-weight: 700;
      letter-spacing: 0.05em;
    }
    .badge.intl { background: #312e81; color: #a5b4fc; }
    .badge.dom  { background: #1e3a2f; color: #4ade80; }

    .ts { font-size: 0.8rem; color: #64748b; white-space: nowrap; }

    .empty {
      text-align: center;
      padding: 4rem 1rem;
      color: #475569;
      font-size: 0.9rem;
    }
    .empty strong { display: block; font-size: 1.1rem; color: #64748b; margin-bottom: 0.4rem; }

    footer {
      margin-top: 1.5rem;
      font-size: 0.75rem;
      color: #334155;
      text-align: center;
    }
  </style>
</head>
<body>
  <header>
    <span class="pulse"></span>
    <h1>Fraud Detection Dashboard</h1>
    <span class="subtitle">Auto-refreshes every {{ refresh }}s &nbsp;·&nbsp; {{ now }}</span>
  </header>

  <div class="stats">
    <div class="stat-card neutral">
      <div class="label">Processed (total)</div>
      <div class="value">{{ total_processed }}</div>
    </div>
    <div class="stat-card danger">
      <div class="label">Flagged (total)</div>
      <div class="value">{{ total }}</div>
    </div>
    <div class="stat-card warn">
      <div class="label">Shown</div>
      <div class="value">{{ shown }}</div>
    </div>
    <div class="stat-card ok">
      <div class="label">Avg Fraud Prob</div>
      <div class="value">{{ avg_prob }}</div>
    </div>
    <div class="stat-card {% if redis_ok %}ok{% else %}danger{% endif %}">
      <div class="label">Redis</div>
      <div class="value">{{ "OK" if redis_ok else "ERR" }}</div>
    </div>
  </div>

  <div class="table-wrap">
    {% if rows %}
    <table>
      <thead>
        <tr>
          <th>#</th>
          <th>Transaction ID</th>
          <th>Card ID</th>
          <th>Amount</th>
          <th>Fraud Probability</th>
          <th>Merchant</th>
          <th>Location</th>
          <th>Timestamp</th>
        </tr>
      </thead>
      <tbody>
        {% for row in rows %}
        <tr>
          <td style="color:#475569">{{ loop.index }}</td>
          <td><span class="txn-id">{{ row.transaction_id[:18] }}…</span></td>
          <td><span class="card-id">{{ row.card_id }}</span></td>
          <td>
            <span class="amount {{ 'high' if row.amount > 1500 else ('mid' if row.amount > 500 else 'low') }}">
              ${{ "%.2f"|format(row.amount) }}
            </span>
          </td>
          <td>
            <div class="prob-bar-wrap">
              <div class="prob-bar-bg">
                <div class="prob-bar-fill" style="width:{{ (row.fraud_probability * 100)|int }}%"></div>
              </div>
              <span class="prob-val {{ 'critical' if row.fraud_probability >= 0.95 else ('high' if row.fraud_probability >= 0.85 else 'mid') }}">
                {{ "%.1f"|format(row.fraud_probability * 100) }}%
              </span>
            </div>
          </td>
          <td style="color:#94a3b8;font-size:0.82rem">{{ row.get("merchant_id", "—") }}</td>
          <td>
            {% if row.get("is_international") == 1 %}
              <span class="badge intl">INTL</span>
            {% else %}
              <span class="badge dom">DOM</span>
            {% endif %}
          </td>
          <td><span class="ts">{{ row.timestamp_fmt }}</span></td>
        </tr>
        {% endfor %}
      </tbody>
    </table>
    {% else %}
    <div class="empty">
      <strong>No flagged transactions yet</strong>
      Waiting for the fraud detector to surface alerts…
    </div>
    {% endif %}
  </div>

  <footer>fraud-detection-engine &nbsp;·&nbsp; dashboard service &nbsp;·&nbsp; port 5002</footer>
</body>
</html>
"""


def _fmt_ts(raw: str) -> str:
    """Convert ISO timestamp to a compact human-readable local-ish string."""
    try:
        dt = datetime.fromisoformat(raw)
        return dt.strftime("%Y-%m-%d %H:%M:%S UTC")
    except Exception:
        return raw or "—"


def _prob_class(p: float) -> str:
    if p >= 0.95:
        return "critical"
    if p >= 0.85:
        return "high"
    return "mid"


@app.get("/")
def index():
    redis_ok = True
    rows = []
    total = 0
    total_processed = 0

    try:
        r = get_redis()
        total = r.zcard("flagged_transactions")
        raw_total = r.get("total_processed")
        total_processed = int(raw_total) if raw_total else 0
        raw_rows = fetch_flagged()
        for txn in raw_rows:
            txn["timestamp_fmt"] = _fmt_ts(txn.get("timestamp", ""))
            rows.append(txn)
    except Exception as exc:
        redis_ok = False
        app.logger.error("Redis error: %s", exc)

    avg_prob = (
        f"{sum(r['fraud_probability'] for r in rows) / len(rows):.1%}" if rows else "—"
    )

    html = render_template_string(
        TEMPLATE,
        rows=rows,
        total=total,
        total_processed=total_processed,
        shown=len(rows),
        avg_prob=avg_prob,
        redis_ok=redis_ok,
        refresh=REFRESH_INTERVAL,
        now=datetime.now(timezone.utc).strftime("%H:%M:%S UTC"),
    )
    return Response(html, mimetype="text/html")


@app.get("/health")
def health():
    try:
        get_redis().ping()
        return {"status": "ok", "redis": "ok"}
    except Exception as exc:
        return {"status": "degraded", "redis": str(exc)}, 503


if __name__ == "__main__":
    app.run(host="0.0.0.0", port=5002, threaded=True)
