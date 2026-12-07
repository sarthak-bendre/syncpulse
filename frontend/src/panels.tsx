import { useEffect, useRef, useState, type FormEvent } from 'react';
import { Activity, ArrowDownLeft, ArrowRight, ArrowUpRight, Clock3, Database, Edit3, FileCode2, ListFilter, Pause, Play, Plus, Search, Trash2, X } from 'lucide-react';
import { Bar, BarChart, CartesianGrid, ResponsiveContainer, Tooltip, XAxis, YAxis } from 'recharts';
import { api, operations, type Bucket, type Change, type Operation, type Order, type Page, type Status } from './stream';

const clock = new Intl.DateTimeFormat('en-GB', { hour: '2-digit', minute: '2-digit', second: '2-digit', timeZone: 'UTC' });
const shortClock = new Intl.DateTimeFormat('en-GB', { hour: '2-digit', minute: '2-digit', timeZone: 'UTC' });
const day = new Intl.DateTimeFormat('en-GB', { month: 'short', day: 'numeric', timeZone: 'UTC' });
export const number = new Intl.NumberFormat('en-US');
const colors = { INSERT: '#53e2ba', UPDATE: '#86a9ff', DELETE: '#f78d9c' };
const opIcons = { INSERT: ArrowDownLeft, UPDATE: Edit3, DELETE: Trash2 };

export function OperationBadge({ operation }: { operation: Operation }) {
  const Icon = opIcons[operation];
  return <span className={'op ' + operation.toLowerCase()}><Icon size={12} />{operation}</span>;
}

export function ActivityChart({ buckets, hours, changeRange }: {
  buckets: Bucket[]; hours: number; changeRange: (value: number) => void;
}) {
  const total = buckets.reduce((count, row) => count + row.INSERT + row.UPDATE + row.DELETE, 0);
  const high = Math.max(0, ...buckets.map(row => row.INSERT + row.UPDATE + row.DELETE));
  const interval = Math.max(1, Math.ceil(high / 4));
  const ticks = [0, interval, interval * 2, interval * 3, interval * 4];
  return <section className="panel activity-panel">
    <div className="panel-header">
      <div><h2><Activity size={17} /> Event volume</h2><p>Committed row changes over time</p></div>
      <select className="control" aria-label="Event volume range" value={hours} onChange={e => changeRange(Number(e.target.value))}>
        <option value={1}>Last hour</option><option value={24}>Last 24 hours</option><option value={168}>Last 7 days</option>
      </select>
    </div>
    <div className="chart-meta"><div><strong>{number.format(total)}</strong><span> events in range</span></div>
      <div className="legend">{operations.map(op => <span key={op}><i style={{ background: colors[op] }} />{op[0] + op.slice(1).toLowerCase()}</span>)}</div>
    </div>
    <div className="chart" aria-label={number.format(total) + ' events in the selected time range'}>
      <ResponsiveContainer width="100%" height="100%" minWidth={0} minHeight={150}>
        <BarChart data={buckets} margin={{ left: 0, top: 8, right: 6, bottom: 0 }}>
          <CartesianGrid stroke="#283238" vertical={false} strokeDasharray="4 4" />
          <XAxis dataKey="time" axisLine={false} tickLine={false} minTickGap={38} tickMargin={12}
            tickFormatter={time => (hours === 168 ? day : shortClock).format(new Date(time))} tick={{ fill: '#8d9ca5', fontSize: 11 }} />
          <YAxis axisLine={false} tickLine={false} allowDecimals={false} width={32}
            ticks={ticks} domain={[0, interval * 4]} tick={{ fill: '#8d9ca5', fontSize: 11 }} />
          <Tooltip cursor={{ fill: '#223237' }} labelFormatter={time => day.format(new Date(time)) + ' · ' + shortClock.format(new Date(time)) + ' UTC'}
            contentStyle={{ background: '#151e23', border: '1px solid #34434a', borderRadius: 8 }} labelStyle={{ color: '#edf4f2' }} />
          {operations.map(op => <Bar key={op} dataKey={op} name={op} fill={colors[op]} stackId="ops" maxBarSize={30} isAnimationActive={false} />)}
        </BarChart>
      </ResponsiveContainer>
    </div>
  </section>;
}

export function EventTable({ events, select, empty = 'No matching events.' }: {
  events: Change[]; select: (event: Change) => void; empty?: string;
}) {
  return <div className="table-scroll"><table>
    <thead><tr><th>Operation</th><th>Table</th><th>Record</th><th className="event-description">Details</th><th>Time <small>UTC</small></th><th><span className="sr-only">Inspect</span></th></tr></thead>
    <tbody>{events.map(event => <tr key={event.seq} onClick={() => select(event)}>
      <td><OperationBadge operation={event.operation} /></td><td className="mono">{event.table}</td>
      <td className="mono muted">#{event.record_id}</td>
      <td className="event-description">{(event.new_data ?? event.old_data)?.customer_name}<span className="cell-divider"> · </span><span className="muted">{(event.new_data ?? event.old_data)?.product_name}</span></td>
      <td className="mono muted">{clock.format(new Date(event.captured_at))}</td>
      <td><button className="icon-button" aria-label={'Inspect event ' + event.seq} onClick={e => { e.stopPropagation(); select(event); }}><ArrowUpRight size={16} /></button></td>
    </tr>)}</tbody>
  </table>{!events.length && <div className="empty">{empty}</div>}</div>;
}

export function LiveEvents({ events, select, explore }: { events: Change[]; select: (event: Change) => void; explore: () => void }) {
  return <section className="panel">
    <div className="panel-header">
      <div><h2><span className="signal-dot" /> Live events</h2><p>Latest changes from <code>demo_source.orders</code></p></div>
      <button className="text-button" onClick={explore}>Event explorer <ArrowRight size={15} /></button>
    </div>
    <EventTable events={events.slice(0, 5)} select={select} empty="Waiting for committed changes." />
  </section>;
}

function mergeEvents(recent: Change[], stored: Change[]) {
  return [...new Map([...recent, ...stored].map(event => [event.seq, event])).values()].sort((a,b) => b.seq-a.seq);
}

export function Explorer({ events, select }: { events: Change[]; select: (event: Change) => void }) {
  const [operation, setOperation] = useState<Operation | ''>('');
  const [search, setSearch] = useState('');
  const [page, setPage] = useState<Page>();
  const [frozen, setFrozen] = useState<Change[]>();
  const [failure, setFailure] = useState('');
  const [loadingMore, setLoadingMore] = useState(false);
  const activeSearch = useRef('');
  const term = search.trim().toLowerCase().replace(/^#/, '');
  const query = new URLSearchParams({ limit: '25' });
  if (operation) query.set('operation', operation);
  if (term) query.set('q', term);
  const queryKey = query.toString();
  useEffect(() => {
    activeSearch.current = queryKey;
    const controller = new AbortController();
    setPage(undefined);
    setFailure('');
    const wait = setTimeout(() => {
      api<Page>('/events?' + queryKey, { signal: controller.signal }).then(setPage).catch(error => {
        if (!controller.signal.aborted) setFailure(error.message);
      });
    }, 200);
    return () => { clearTimeout(wait); controller.abort(); };
  }, [queryKey]);
  const latest = (frozen ?? events).filter(event => (!operation || event.operation === operation) &&
    (!term || String(event.record_id) === term || event.event_id.includes(term) || event.table.includes(term) ||
      [event.old_data, event.new_data].some(row => row && JSON.stringify(row).toLowerCase().includes(term))));
  const stored = (page?.events ?? []).filter(event => !frozen || event.seq <= (frozen[0]?.seq ?? 0));
  const visible = mergeEvents(latest, stored);
  async function loadMore() {
    const oldestStored = page?.events.at(-1);
    if (!page || !oldestStored || loadingMore) return;
    setLoadingMore(true);
    try {
      const older = await api<Page>('/events?' + queryKey + '&before=' + oldestStored.seq);
      if (activeSearch.current === queryKey) setPage({ ...older, events: mergeEvents(page.events, older.events) });
    } catch (error) {
      if (activeSearch.current === queryKey) setFailure((error as Error).message);
    } finally { setLoadingMore(false); }
  }
  return <section className="panel">
    <div className="filters">
      <label className="search"><Search size={16} /><input value={search} maxLength={100} onChange={e => setSearch(e.target.value)} placeholder="Search records, customers, or products" aria-label="Search events" /></label>
      <label className="select-label"><ListFilter size={16} /><select aria-label="Filter operation" value={operation} onChange={e => setOperation(e.target.value as Operation | '')}>
        <option value="">All operations</option>{operations.map(op => <option key={op}>{op}</option>)}
      </select></label>
      <button className="control" onClick={() => setFrozen(frozen ? undefined : events)}>{frozen ? <Play size={15} /> : <Pause size={15} />}{frozen ? 'Resume feed' : 'Pause feed'}</button>
    </div>
    {failure && <p className="error-line" role="alert">{failure}</p>}
    <EventTable events={visible} select={select} empty={!page && !failure ? 'Loading events…' : 'No matching events.'} />
    {page?.has_more && <div className="panel-footer"><button className="control" disabled={loadingMore} onClick={loadMore}>{loadingMore ? 'Loading…' : 'Load older events'}</button></div>}
  </section>;
}

export function Timeline({ recent, select, record, choose }: {
  recent: Change[]; select: (event: Change) => void; record: number | null; choose: (id: number) => void;
}) {
  const [input, setInput] = useState(record ? String(record) : '');
  const [page, setPage] = useState<Page | null>(null);
  const [error, setError] = useState('');
  useEffect(() => {
    setInput(record ? String(record) : '');
    setPage(null);
    setError('');
    if (!record) return;
    const controller = new AbortController();
    api<Page>('/records/orders/' + record + '/history', { signal: controller.signal }).then(setPage)
      .catch(failure => { if (!controller.signal.aborted) setError(failure.message); });
    return () => controller.abort();
  }, [record]);
  const events = mergeEvents(recent.filter(event => event.record_id === record), page?.events ?? []);
  async function loadMore() {
    const oldest = page?.events.at(-1);
    if (!oldest) return;
    try {
      const older = await api<Page>('/records/orders/' + record + '/history?before=' + oldest.seq);
      setPage(current => current && current === page ? { ...older, events: mergeEvents(current.events, older.events) } : current);
    } catch (failure) { setError((failure as Error).message); }
  }
  return <section className="panel">
    <form className="filters" onSubmit={e => { e.preventDefault(); choose(Number(input)); }}>
      <label className="search"><Clock3 size={16} /><input type="number" min="1" max="2147483647" required placeholder="Enter an order ID" aria-label="Order ID" value={input} onChange={e => setInput(e.target.value)} /></label>
      <button className="primary" type="submit">Find record</button>
    </form>
    {error && <p className="error-line" role="alert">{error}</p>}
    {record ? <EventTable events={events} select={select} empty={page ? 'No history for this record.' : 'Loading record history…'} /> : <div className="empty"><Clock3 size={23} />Enter an order ID to see its change history.</div>}
    {page?.has_more && <div className="panel-footer"><button className="control" onClick={loadMore}>Load older events</button></div>}
  </section>;
}

export function Playground({ orders, timeline, disabled, readOnly }: {
  orders: Order[]; timeline: (id: number) => void; disabled: boolean; readOnly: boolean;
}) {
  const [editing, setEditing] = useState<Order | 'new' | null>(null);
  const [deleting, setDeleting] = useState<Order | null>(null);
  const [notice, setNotice] = useState('');
  const [failure, setFailure] = useState('');
  const [saving, setSaving] = useState(false);
  const order = editing === 'new' ? null : editing;
  function close() { if (!saving) { setEditing(null); setDeleting(null); setFailure(''); } }
  async function save(event: FormEvent<HTMLFormElement>) {
    event.preventDefault();
    const values = Object.fromEntries(new FormData(event.currentTarget));
    setSaving(true);
    setFailure('');
    try {
      const saved = await api<Order>(order ? '/orders/' + order.id : '/orders', {
        method: order ? 'PATCH' : 'POST', headers: { 'Content-Type': 'application/json' }, body: JSON.stringify(values)
      });
      setNotice('Order #' + saved.id + (order ? ' updated.' : ' created.'));
      setEditing(null);
    } catch (error) { setFailure((error as Error).message); }
    finally { setSaving(false); }
  }
  async function remove() {
    if (!deleting) return;
    setSaving(true);
    setFailure('');
    try {
      await api('/orders/' + deleting.id, { method: 'DELETE' });
      setNotice('Order #' + deleting.id + ' deleted.');
      setDeleting(null);
    } catch (error) { setFailure((error as Error).message); }
    finally { setSaving(false); }
  }
  return <section className="panel">
    <div className="panel-header">
      <div><h2><Database size={17} /> Orders</h2><p><code>demo_source.orders</code> · {orders.length} records</p></div>
      {!readOnly && <button className="primary" onClick={() => setEditing('new')} disabled={disabled}><Plus size={16} /> New order</button>}
    </div>
    {notice && <p className="notice" role="status">{notice}</p>}
    <div className="table-scroll"><table><thead><tr><th>Order</th><th>Customer</th><th>Product</th><th>Status</th>{!readOnly && <th>Actions</th>}</tr></thead>
      <tbody>{orders.map(row => <tr key={row.id}>
        <td><button className="text-button mono" onClick={() => timeline(row.id)}>#{row.id}</button></td><td>{row.customer_name}</td><td>{row.product_name}</td>
        <td><span className={'order-status ' + row.status}>{row.status}</span></td>
        {!readOnly && <td><div className="row-actions"><button className="icon-button" disabled={disabled} onClick={() => setEditing(row)} aria-label={'Edit order ' + row.id}><Edit3 size={15} /></button>
          <button className="icon-button danger" disabled={disabled} onClick={() => setDeleting(row)} aria-label={'Delete order ' + row.id}><Trash2 size={15} /></button></div></td>}
      </tr>)}</tbody></table>{!orders.length && <div className="empty">No orders yet.</div>}</div>
    {editing && <Modal title={order ? 'Edit order #' + order.id : 'New order'} close={close}>
      <form className="order-form" onSubmit={save}>
        <label>Customer name<input autoFocus name="customer_name" required maxLength={120} defaultValue={order?.customer_name} /></label>
        <label>Product name<input name="product_name" required maxLength={160} defaultValue={order?.product_name} /></label>
        <label>Status<select name="status" defaultValue={order?.status ?? 'pending'}>
          {(['pending', 'shipped', 'delivered'] as Status[]).map(status => <option key={status} value={status}>{status}</option>)}
        </select></label>
        {failure && <p className="error-line" role="alert">{failure}</p>}
        <div className="modal-actions"><button type="button" className="control" onClick={close} disabled={saving}>Cancel</button><button className="primary" disabled={saving}>{saving ? 'Saving…' : 'Save order'}</button></div>
      </form>
    </Modal>}
    {deleting && <Modal title={'Delete order #' + deleting.id + '?'} close={close}>
      <p className="muted">The order for {deleting.customer_name} will be removed. Its change history will remain available.</p>
      {failure && <p className="error-line" role="alert">{failure}</p>}
      <div className="modal-actions"><button className="control" onClick={close} disabled={saving}>Cancel</button><button className="delete-button" onClick={remove} disabled={saving}>{saving ? 'Deleting…' : 'Delete order'}</button></div>
    </Modal>}
  </section>;
}

function Modal({ title, close, children, wide }: { title: string; close: () => void; children: React.ReactNode; wide?: boolean }) {
  const dialog = useRef<HTMLDialogElement>(null);
  useEffect(() => { dialog.current?.showModal(); }, []);
  return <dialog ref={dialog} className={wide ? 'wide' : ''} aria-label={title} onCancel={e => { e.preventDefault(); close(); }}
    onClick={e => { if (e.target === e.currentTarget) close(); }}>
    <div className="modal-inner"><div className="modal-title"><h2>{title}</h2><button className="icon-button" aria-label="Close dialog" onClick={close}><X size={20} /></button></div>{children}</div>
  </dialog>;
}

export function Inspector({ event, close, timeline }: { event: Change; close: () => void; timeline: (id: number) => void }) {
  return <Modal title={'Event #' + event.seq} close={close} wide>
    <div className="inspector-meta"><OperationBadge operation={event.operation} /><code>{event.table} / #{event.record_id}</code><span className="muted mono">{clock.format(new Date(event.captured_at))} UTC</span></div>
    <div className="images">{[['Before', event.old_data], ['After', event.new_data]].map(([label, image]) =>
      <div key={String(label)}><h3><FileCode2 size={15} />{String(label)}</h3><pre>{image ? JSON.stringify(image, null, 2) : 'null'}</pre></div>)}</div>
    <div className="field-list"><span className="muted">Changed fields</span>{event.changed_fields.map(field => <code key={field}>{field}</code>)}</div>
    <div className="modal-actions"><button className="control" onClick={() => timeline(event.record_id)}><Clock3 size={16} /> Record timeline</button></div>
  </Modal>;
}
