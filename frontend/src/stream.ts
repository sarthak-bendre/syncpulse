import { useEffect, useRef, useState } from 'react';

export type Operation = 'INSERT' | 'UPDATE' | 'DELETE';
export type Status = 'pending' | 'shipped' | 'delivered';
export type Order = { id: number; customer_name: string; product_name: string; status: Status; updated_at: string };
export type Change = {
  seq: number; event_id: string; table: 'orders'; operation: Operation; record_id: number;
  old_data: Order | null; new_data: Order | null; changed_fields: string[];
  source_timestamp: string; captured_at: string;
};
export type Bucket = { time: string } & Record<Operation, number>;
export type CDC = { state: string; message: string; cursor: { file: string; position: number } | null; clients: number };
export type Overview = { seq: number; events: Change[]; orders: Order[]; buckets: Bucket[];
  total_events: number; order_count: number; cdc: CDC; public_demo: boolean };
export type Page = { seq: number; events: Change[]; has_more: boolean };
export const operations: Operation[] = ['INSERT', 'UPDATE', 'DELETE'];

export async function api<T>(path: string, options?: RequestInit): Promise<T> {
  const response = await fetch('/api/v1' + path, options);
  if (!response.ok) {
    const body = await response.json().catch(() => ({}));
    throw new Error(typeof body.detail === 'string' ? body.detail : 'The request could not be completed.');
  }
  return response.status === 204 ? undefined as T : response.json();
}

function applyEvents(snapshot: Overview, events: Change[]): Overview {
  const fresh = events.filter(event => event.seq > snapshot.seq);
  if (!fresh.length) return snapshot;
  const orders = new Map(snapshot.orders.map(row => [row.id, row]));
  const points = new Map(snapshot.buckets.map(point => [Date.parse(point.time), { ...point }]));
  const width = Date.parse(snapshot.buckets[1].time) - Date.parse(snapshot.buckets[0].time);
  for (const event of fresh) {
    if (event.old_data) orders.delete(event.old_data.id);
    if (event.new_data) orders.set(event.new_data.id, event.new_data);
    const time = Math.floor(Date.parse(event.captured_at) / width) * width;
    const point = points.get(time) ?? { time: new Date(time).toISOString(), INSERT: 0, UPDATE: 0, DELETE: 0 };
    point[event.operation]++;
    points.set(time, point);
  }
  const latest = Math.max(...points.keys());
  const buckets = snapshot.buckets.map((_, index) => {
    const time = latest - (snapshot.buckets.length - 1 - index) * width;
    return points.get(time) ?? { time: new Date(time).toISOString(), INSERT: 0, UPDATE: 0, DELETE: 0 };
  });
  return { ...snapshot, seq: fresh[fresh.length - 1].seq, buckets, order_count: orders.size,
    orders: [...orders.values()].sort((a, b) => b.id - a.id),
    total_events: snapshot.total_events + fresh.length, events: [...fresh].reverse().concat(snapshot.events).slice(0, 100) };
}

export function useStream() {
  const [data, setData] = useState<Overview>();
  const [connection, setConnection] = useState('Connecting');
  const [error, setError] = useState('');
  const [cdc, setCDC] = useState<CDC>();
  const [hours, setHours] = useState(24);
  const desired = useRef(24);
  const changes = useRef<Change[]>([]);
  const requests = useRef(0);
  useEffect(() => {
    let socket: WebSocket;
    let reconnect: ReturnType<typeof setTimeout>;
    let disposed = false;
    let attempts = 0;
    const attach = () => {
      const url = new URL('/ws/events', window.location.href);
      url.protocol = url.protocol === 'https:' ? 'wss:' : 'ws:';
      socket = new WebSocket(url);
      const controller = new AbortController();
      let pending: Change[] = [];
      let ready = false;
      socket.onopen = () => socket.send(JSON.stringify({ type: 'subscribe', workspace: 'demo', tables: ['orders'] }));
      socket.onmessage = async ({ data: raw }) => {
        if (disposed || controller.signal.aborted) return;
        const message = JSON.parse(raw);
        if (message.cdc) setCDC(message.cdc);
        if (message.type === 'subscribed') {
          try {
            const snapshot = await api<Overview>('/overview?hours=' + desired.current, { signal: controller.signal });
            if (disposed || controller.signal.aborted) return;
            setData(applyEvents(snapshot, pending));
            changes.current = pending;
            pending = [];
            attempts = 0;
            ready = true;
            setConnection('Connected');
            setError('');
          } catch (failure) {
            if (!controller.signal.aborted && !disposed) {
              setError((failure as Error).message);
              socket.close();
            }
          }
        }
        if (message.type.startsWith('database_')) {
          if (ready) {
            changes.current = [...changes.current, message].slice(-1000);
            setData(current => current && applyEvents(current, [message]));
          } else if (pending.length < 1000) {
            pending.push(message);
          } else {
            socket.close();
          }
        }
      };
      socket.onclose = () => {
        controller.abort();
        if (disposed) return;
        requests.current++;
        setConnection('Reconnecting');
        reconnect = setTimeout(attach, Math.min(12_000, 500 * 2 ** attempts++));
      };
    };
    attach();
    return () => {
      disposed = true;
      clearTimeout(reconnect);
      socket?.close();
    };
  }, []);
  async function changeRange(next: number) {
    const request = ++requests.current;
    try {
      const snapshot = await api<Overview>('/overview?hours=' + next);
      if (request !== requests.current) return;
      desired.current = next;
      setHours(next);
      setData(applyEvents(snapshot, changes.current));
      setError('');
    } catch (failure) {
      if (request === requests.current) setError((failure as Error).message);
    }
  }
  return { data, cdc, connection, error, hours, changeRange };
}
