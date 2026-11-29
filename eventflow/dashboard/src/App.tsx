import { FormEvent, useCallback, useEffect, useRef, useState } from "react";
import { fetchOrders, fetchSummary, placeOrder, type Order, type OrderStatus, type Summary } from "./api";

const REPO_URL = "https://github.com/jindalyash07/streamforge";
const POLL_MS = 1500;
const DECLINE_LIMIT = 100000;

const STATUS_LABEL: Record<OrderStatus, string> = {
  created: "Processing",
  paid: "Paid",
  payment_failed: "Declined",
};

const inr = new Intl.NumberFormat("en-IN", { style: "currency", currency: "INR", maximumFractionDigits: 0 });

/** What this browser knows about the orders it placed: when, and how long the pipeline took. */
interface Tracked {
  correlationId: string;
  placedAt: number;
  settledMs?: number;
}

function timeAgo(iso: string | null): string {
  if (!iso) return "";
  const seconds = Math.max(0, Math.round((Date.now() - Date.parse(iso)) / 1000));
  if (seconds < 60) return `${seconds}s ago`;
  if (seconds < 3600) return `${Math.floor(seconds / 60)}m ago`;
  if (seconds < 86400) return `${Math.floor(seconds / 3600)}h ago`;
  return `${Math.floor(seconds / 86400)}d ago`;
}

function newCorrelationId(): string {
  return `web-${crypto.randomUUID().slice(0, 8)}`;
}

export default function App() {
  const [orders, setOrders] = useState<Order[]>([]);
  const [summary, setSummary] = useState<Summary | null>(null);
  const [offline, setOffline] = useState(false);
  const [customer, setCustomer] = useState("Recruiter");
  const [product, setProduct] = useState("Mechanical keyboard");
  const [amount, setAmount] = useState("4999");
  const [submitting, setSubmitting] = useState(false);
  const [formError, setFormError] = useState<string | null>(null);
  const [tracked, setTracked] = useState<Record<string, Tracked>>({});
  const trackedRef = useRef(tracked);
  trackedRef.current = tracked;

  const refresh = useCallback(async () => {
    try {
      const [latest, totals] = await Promise.all([fetchOrders(), fetchSummary()]);
      setOrders(latest);
      setSummary(totals);
      setOffline(false);
      // Record how long each of our orders took to reach a final status.
      const settledNow = latest.filter((o) => o.status !== "created" && trackedRef.current[o.order_id]?.settledMs === undefined);
      if (settledNow.length) {
        setTracked((prev) => {
          const next = { ...prev };
          for (const o of settledNow) {
            const entry = next[o.order_id];
            if (entry) next[o.order_id] = { ...entry, settledMs: performance.now() - entry.placedAt };
          }
          return next;
        });
      }
    } catch {
      setOffline(true);
    }
  }, []);

  useEffect(() => {
    refresh();
    const timer = window.setInterval(() => {
      if (document.visibilityState === "visible") refresh();
    }, POLL_MS);
    return () => window.clearInterval(timer);
  }, [refresh]);

  async function submit(event: FormEvent) {
    event.preventDefault();
    const value = Number(amount);
    if (!Number.isFinite(value) || value <= 0) {
      setFormError("Enter an amount above zero.");
      return;
    }
    setSubmitting(true);
    setFormError(null);
    const correlationId = newCorrelationId();
    const placedAt = performance.now();
    try {
      const created = await placeOrder({ customer_name: customer.trim(), product_name: product.trim(), amount: value }, correlationId);
      setTracked((prev) => ({ ...prev, [created.order_id]: { correlationId, placedAt } }));
      await refresh();
    } catch (error) {
      setFormError(error instanceof Error ? error.message : "Something went wrong.");
    } finally {
      setSubmitting(false);
    }
  }

  const latestMine = orders.find((o) => tracked[o.order_id]);
  const mineInfo = latestMine ? tracked[latestMine.order_id] : undefined;

  return (
    <div className="page">
      <header className="masthead">
        <div>
          <p className="eyebrow">Live demo</p>
          <h1>StreamForge</h1>
          <p className="lede">
            An event-driven order pipeline. Four FastAPI services share no calls, only Kafka events, and each step is one
            database transaction with a transactional outbox.
          </p>
        </div>
        <nav className="links" aria-label="Project links">
          <a href={REPO_URL} target="_blank" rel="noreferrer">Source on GitHub</a>
          <a href="/docs" target="_blank" rel="noreferrer">API docs</a>
        </nav>
      </header>

      {offline && (
        <div className="banner" role="status">
          The API isn't answering right now. The page will reconnect on its own.
        </div>
      )}

      <section className="stats" aria-label="Live totals from the Analytics Service">
        <Stat label="Orders" value={summary ? summary.total_orders.toLocaleString("en-IN") : "–"} />
        <Stat label="Captured revenue" value={summary ? inr.format(Number(summary.total_revenue)) : "–"} />
        <Stat label="Payment success" value={summary ? `${Number(summary.payment_success_rate).toFixed(0)}%` : "–"} />
        <Stat label="Notifications sent" value={summary ? summary.notification_sent_count.toLocaleString("en-IN") : "–"} />
      </section>

      <main className="grid">
        <section className="panel">
          <h2>Place an order</h2>
          <form onSubmit={submit} className="form">
            <label>
              Customer
              <input value={customer} onChange={(e) => setCustomer(e.target.value)} maxLength={255} required />
            </label>
            <label>
              Product
              <input value={product} onChange={(e) => setProduct(e.target.value)} maxLength={255} required />
            </label>
            <label>
              Amount (₹)
              <input
                value={amount}
                onChange={(e) => setAmount(e.target.value)}
                inputMode="decimal"
                required
                aria-describedby="amount-hint"
              />
            </label>
            <p id="amount-hint" className="hint">
              The simulated payment provider declines anything above {inr.format(DECLINE_LIMIT)}.
            </p>
            <div className="actions">
              <button type="submit" disabled={submitting}>
                {submitting ? "Placing…" : "Place order"}
              </button>
              <button type="button" className="secondary" onClick={() => setAmount("250000")} disabled={submitting}>
                Make it decline
              </button>
            </div>
            {formError && (
              <p className="error" role="alert">
                {formError}
              </p>
            )}
          </form>

          {latestMine && mineInfo && (
            <div className="trace" aria-live="polite">
              <p className="trace-title">Your latest order</p>
              <ol className="steps">
                <Step done label="Order and outbox row saved in one transaction" />
                <Step done={latestMine.status !== "created"} label="Payment Service consumed order.created" />
                <Step
                  done={latestMine.status !== "created"}
                  label={latestMine.status === "payment_failed" ? "payment.failed came back to the Order Service" : "payment.success came back to the Order Service"}
                />
              </ol>
              <p className="trace-meta">
                Correlation ID <code>{mineInfo.correlationId}</code>
                {mineInfo.settledMs !== undefined && <> · settled in {(mineInfo.settledMs / 1000).toFixed(1)} s</>}
              </p>
            </div>
          )}
        </section>

        <section className="panel">
          <div className="panel-head">
            <h2>Recent orders</h2>
            <span className="live">
              <span className="dot" aria-hidden="true" /> live
            </span>
          </div>
          {orders.length === 0 ? (
            <p className="empty">No orders yet. Place the first one.</p>
          ) : (
            <div className="table-wrap">
              <table>
                <thead>
                  <tr>
                    <th scope="col">Customer</th>
                    <th scope="col">Product</th>
                    <th scope="col" className="num">Amount</th>
                    <th scope="col">Status</th>
                    <th scope="col" className="num">Placed</th>
                  </tr>
                </thead>
                <tbody>
                  {orders.map((order) => (
                    <tr key={order.order_id} className={tracked[order.order_id] ? "mine" : undefined}>
                      <td>{order.customer_name}</td>
                      <td>{order.product_name}</td>
                      <td className="num">{inr.format(Number(order.amount))}</td>
                      <td>
                        <span className={`badge ${order.status}`}>{STATUS_LABEL[order.status] ?? order.status}</span>
                      </td>
                      <td className="num muted">{timeAgo(order.created_at)}</td>
                    </tr>
                  ))}
                </tbody>
              </table>
            </div>
          )}
          <p className="note">Demo data: orders placed here are visible to every visitor.</p>
        </section>
      </main>

      <footer className="footer">
        <p>
          Order → <code>order.created</code> → Payment → <code>payment.success</code> / <code>payment.failed</code> →
          Order status, Notification and Analytics. Built by Yash Jindal with FastAPI, Apache Kafka, PostgreSQL, Redis and
          React.
        </p>
      </footer>
    </div>
  );
}

function Stat({ label, value }: { label: string; value: string }) {
  return (
    <div className="stat">
      <span className="stat-label">{label}</span>
      <span className="stat-value">{value}</span>
    </div>
  );
}

function Step({ done, label }: { done: boolean; label: string }) {
  return (
    <li className={done ? "step done" : "step"}>
      <span className="marker" aria-hidden="true">{done ? "✓" : ""}</span>
      <span>{label}</span>
      <span className="sr-only">{done ? " (done)" : " (waiting)"}</span>
    </li>
  );
}
