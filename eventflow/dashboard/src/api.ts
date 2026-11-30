export type OrderStatus = "created" | "paid" | "payment_failed";

export interface Order {
  order_id: string;
  customer_name: string;
  product_name: string;
  amount: string;
  status: OrderStatus;
  created_at: string | null;
}

export interface Summary {
  total_orders: number;
  total_revenue: string;
  payment_success_count: number;
  payment_failed_count: number;
  payment_success_rate: string;
  notification_sent_count: number;
  updated_at: string | null;
}

export interface NewOrder {
  customer_name: string;
  product_name: string;
  amount: number;
}

async function request<T>(path: string, init?: RequestInit): Promise<T> {
  const response = await fetch(path, init);
  if (!response.ok) {
    let detail = `${response.status} ${response.statusText}`;
    try {
      const body = await response.json();
      if (typeof body?.detail === "string") detail = body.detail;
      else if (Array.isArray(body?.detail) && body.detail[0]?.msg) detail = body.detail[0].msg;
    } catch {
      // keep the status text
    }
    throw new Error(detail);
  }
  return (await response.json()) as T;
}

export const fetchOrders = (limit = 12) => request<Order[]>(`/orders?limit=${limit}`);

export const fetchSummary = () => request<Summary>("/analytics/summary");

/** Places an order, tagging it with a correlation ID that every downstream event carries. */
export const placeOrder = (order: NewOrder, correlationId: string) =>
  request<{ order_id: string; status: OrderStatus }>("/orders", {
    method: "POST",
    headers: { "Content-Type": "application/json", "X-Correlation-ID": correlationId },
    body: JSON.stringify(order),
  });
