import { useEffect, useState, type ReactNode } from 'react';
import { createRoot } from 'react-dom/client';
import { Activity, ArrowUpRight, AudioWaveform, ChevronRight, CircleHelp, Clock3, Database, FlaskConical, LayoutDashboard, Radio, Rows3, Waypoints } from 'lucide-react';
import { ActivityChart, Explorer, Inspector, LiveEvents, number, Playground, Timeline } from './panels';
import { useStream, type Change } from './stream';
import './style.css';

const navigation = [
  { key: 'overview', label: 'Overview', icon: LayoutDashboard, description: 'Monitor database changes as they happen.' },
  { key: 'events', label: 'Event Explorer', icon: Rows3, description: 'Search and inspect committed row changes.' },
  { key: 'playground', label: 'Database Playground', icon: FlaskConical, description: 'Create, edit, and delete orders in the demo database.' },
  { key: 'timeline', label: 'Record Timeline', icon: Clock3, description: 'Trace the inserts, updates, and deletes for a single order.' },
] as const;
type View = typeof navigation[number]['key'];

function route(): View {
  const hash = location.hash.slice(1);
  return navigation.find(item => item.key === hash)?.key ?? 'overview';
}

function Metric({ title, value, note, icon, tone }: { title: string; value: ReactNode; note: ReactNode; icon: ReactNode; tone: string }) {
  return <article className="metric panel">
    <div className="metric-top"><span>{title}</span><span className={'tile-icon ' + tone}>{icon}</span></div>
    <strong>{value}</strong>
    <div className="metric-note">{note}</div>
  </article>;
}

function App() {
  const { data, cdc, connection, error, hours, changeRange } = useStream();
  const [view, setView] = useState<View>(route);
  const [event, select] = useState<Change>();
  const [record, setRecord] = useState<number | null>(null);
  useEffect(() => {
    const update = () => { setView(route()); select(undefined); };
    window.addEventListener('hashchange', update);
    return () => window.removeEventListener('hashchange', update);
  }, []);
  function go(next: View) { location.hash = next; }
  function showTimeline(id: number) { setRecord(id); select(undefined); go('timeline'); }
  const active = navigation.find(item => item.key === view)!;
  const live = cdc?.state === 'connected' && connection === 'Connected';
  const source = cdc?.state === 'connected' ? 'Online' : cdc?.state === 'resync_required' ? 'Paused' : 'Connecting';
  const events = data?.events ?? [];
  return <div className="shell">
    <aside className="sidebar">
      <a className="brand" href="#overview"><span className="brand-mark"><AudioWaveform size={25} strokeWidth={2.25} /></span>
        <span>Sync<span>Pulse</span><small>Database monitoring</small></span>
      </a>
      <div className="workspace"><span className="workspace-icon"><Database size={16} /></span><div><strong>Demo Workspace</strong><small>MySQL 8.4</small></div></div>
      <nav aria-label="Main navigation">
        <span className="nav-label">WORKSPACE</span>
        {navigation.map(({ key, label, icon: Icon }) => <a key={key} className={'nav-link ' + (view === key ? 'active' : '')}
          href={'#' + key} aria-current={view === key ? 'page' : undefined}><Icon size={18} /><span>{label}</span></a>)}
      </nav>
      <div className="sidebar-bottom"><a className="nav-link" href="/docs" target="_blank" rel="noreferrer"><CircleHelp size={18} /><span>API documentation</span><ArrowUpRight size={14} /></a></div>
    </aside>
    <main>
      <header className="topbar">
        <div className="breadcrumb"><span>Workspace</span><ChevronRight size={14} /><strong>{active.label}</strong></div>
        <div className={'connection ' + (live ? 'healthy' : '')}><span className="signal-dot" />{live ? 'Live stream' : source === 'Paused' ? 'Capture paused' : connection === 'Connected' ? 'Connecting to MySQL' : connection}</div>
      </header>
      <div className="content">
        <div className="page-heading"><div><h1>{view === 'overview' ? 'Database overview' : active.label}</h1><p>{view === 'playground' && data?.public_demo ? 'Browse the sample orders in this read-only demo.' : active.description}</p></div>
          {view === 'overview' && <button className="primary" onClick={() => go('playground')}><FlaskConical size={16} /> Open playground <ArrowUpRight size={15} /></button>}</div>
        {error && <p className="error-line" role="alert">{error}</p>}
        {cdc?.state === 'resync_required' && <p className="error-line" role="alert">{cdc.message}</p>}
        {view === 'overview' && <>
          <div className="metrics">
            <Metric title="Total events" value={data ? number.format(data.total_events) : '—'} note="Committed row changes" icon={<Activity size={18} />} tone="mint" />
            <Metric title="Tracked orders" value={data ? number.format(data.order_count) : '—'} note={<code>demo_source.orders</code>} icon={<Database size={18} />} tone="blue" />
            <Metric title="Connected clients" value={data ? number.format(cdc?.clients ?? 0) : '—'} note="Active WebSocket subscriptions" icon={<Waypoints size={18} />} tone="violet" />
            <Metric title="CDC listener" value={source} note={<><span className={'tiny-dot ' + (source === 'Online' ? 'on' : '')} /> {cdc?.message || 'Establishing connection'}</>} icon={<Radio size={18} />} tone="mint" />
          </div>
          <div className="monitor-grid">
            <ActivityChart buckets={data?.buckets ?? []} hours={hours} changeRange={changeRange} />
            <section className="panel source-panel">
              <div className="panel-header"><div><h2><Database size={17} /> Source details</h2><p>Primary database connection</p></div></div>
              <div className="source-identity"><span className="source-icon"><Database size={20} /></span><div><strong>MySQL Primary</strong><code>demo_source</code></div><span className={'source-tag ' + (source === 'Online' ? 'online' : '')}>{source}</span></div>
              <dl>
                <div><dt>Capture mode</dt><dd>Row-based binlog</dd></div>
                <div><dt>Monitored table</dt><dd><code>orders</code></dd></div>
                <div><dt>Binlog file</dt><dd><code>{cdc?.cursor?.file ?? '—'}</code></dd></div>
                <div><dt>Position</dt><dd><code>{cdc?.cursor ? number.format(cdc.cursor.position) : '—'}</code></dd></div>
              </dl>
            </section>
          </div>
          <LiveEvents events={events} select={select} explore={() => go('events')} />
        </>}
        {view === 'events' && <Explorer events={events} select={select} />}
        {view === 'playground' && <Playground orders={data?.orders ?? []} timeline={showTimeline} disabled={!live} readOnly={data?.public_demo ?? false} />}
        {view === 'timeline' && <Timeline recent={events} select={select} record={record} choose={setRecord} />}
      </div>
    </main>
    {event && <Inspector event={event} close={() => select(undefined)} timeline={showTimeline} />}
  </div>;
}

createRoot(document.getElementById('root')!).render(<App />);
