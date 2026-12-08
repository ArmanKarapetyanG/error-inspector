import {
  ArrowUpRight,
  ChevronRight,
  History,
  Inbox,
  ScanLine,
  UserRound,
  Workflow,
} from 'lucide-react';
import { useEffect, useState } from 'react';
import { ApiError, getSession, subscribeAuthFailure } from './api/client';
import riverThemeUrl from './river-theme.css?url&no-inline';
import { HistoryPage } from './pages/HistoryPage';
import { RecordsPage } from './pages/RecordsPage';
import type { Session } from './types/api';

type Page = 'messages' | 'history' | 'river';
const pages = [
  { id: 'messages', name: 'Messages', icon: Inbox },
  { id: 'history', name: 'History', icon: History },
  { id: 'river', name: 'River UI', icon: Workflow },
] as const;

export default function App() {
  const [session, setSession] = useState<Session | null>(null);
  const [sessionError, setSessionError] = useState<ApiError | null>(null);
  const [sessionRevision, setSessionRevision] = useState(0);
  const [page, setPage] = useState<Page>(currentPage);
  const [hasOpenedMessages, setHasOpenedMessages] = useState(() => currentPage() === 'messages');
  const [isBusy, setIsBusy] = useState(false);
  const [recordToOpen, setRecordToOpen] = useState<{ id: string; revision: number } | null>(null);

  useEffect(
    () =>
      subscribeAuthFailure((error) => {
        setSession(null);
        setSessionError(error);
      }),
    [],
  );

  useEffect(() => {
    const controller = new AbortController();
    setSessionError(null);
    getSession(controller.signal)
      .then((next) => {
        if (!controller.signal.aborted) setSession(next);
      })
      .catch((error: unknown) => {
        if (!controller.signal.aborted) {
          setSession(null);
          setSessionError(
            error instanceof ApiError ? error : new ApiError('Unable to load session.'),
          );
        }
      });
    return () => controller.abort();
  }, [sessionRevision]);

  useEffect(() => {
    const handleNavigation = () => {
      const next = currentPage();
      if (next === 'messages') setHasOpenedMessages(true);
      setPage(next);
    };
    window.addEventListener('hashchange', handleNavigation);
    return () => window.removeEventListener('hashchange', handleNavigation);
  }, []);

  function navigate(next: Page) {
    if (isBusy) return;
    if (next === 'messages') setHasOpenedMessages(true);
    setPage(next);
    window.location.hash = next;
  }

  function inspectRecord(id: string) {
    setRecordToOpen((previous) => ({ id, revision: (previous?.revision ?? 0) + 1 }));
    navigate('messages');
  }

  return (
    <div className="workspace">
      <aside className="rail">
        <div className="brand">
          <span className="brand-mark">
            <ScanLine size={23} />
          </span>
          <span>Error Inspector</span>
        </div>
        {session && (
          <nav aria-label="Main navigation" className="rail-nav">
            {pages.map(({ id, name, icon: Icon }) => (
              <button
                type="button"
                key={id}
                onClick={() => navigate(id)}
                disabled={isBusy}
                aria-current={page === id ? 'page' : undefined}
              >
                <Icon size={17} />
                <span>{name}</span>
                {page === id && <ChevronRight className="nav-chevron" size={14} />}
              </button>
            ))}
          </nav>
        )}
        {session && (
          <div className="identity">
            <UserRound size={18} aria-hidden="true" />
            <div>
              <strong title={session.email || session.username || session.subject}>
                {session.display_name || session.email || session.username || 'Local access'}
              </strong>
              <small>
                {session.can_write ? 'Read & write' : 'Read only'}
                {!session.authenticated && ' · Auth off'}
              </small>
            </div>
          </div>
        )}
      </aside>
      <div className="workarea">
        <header className="topbar">
          <span className="brand-name">dlq</span>
          <span className="topbar-rule" />
          <span>Recovery console</span>
          <span className="product-version">Error Inspector</span>
        </header>
        <main className="content">
          {!session ? (
            <section
              aria-label="Session access"
              className="mx-auto mt-8 max-w-lg border border-line bg-panel p-6"
            >
              {sessionError ? (
                <>
                  <h2 className="text-lg font-semibold">
                    {sessionError.status === 401
                      ? 'Sign in required'
                      : sessionError.status === 403
                        ? 'Access denied'
                        : 'Unable to load your session'}
                  </h2>
                  <p role="alert" className="mt-3 text-sm leading-6 text-muted">
                    {sessionError.status === 401
                      ? 'Sign in with your team account to continue.'
                      : sessionError.status === 403
                        ? 'Your account does not have access to this inspector. Ask the service owner for the appropriate access group.'
                        : sessionError.message}
                  </p>
                  <div className="mt-5 flex flex-wrap gap-2">
                    {sessionError.status === 401 && (
                      <button
                        type="button"
                        onClick={() => window.location.reload()}
                        className="btn btn-primary"
                      >
                        Sign in
                      </button>
                    )}
                    <button
                      type="button"
                      className="btn"
                      onClick={() => setSessionRevision((value) => value + 1)}
                    >
                      Retry
                    </button>
                  </div>
                </>
              ) : (
                <p role="status" className="text-sm text-muted">
                  Checking access…
                </p>
              )}
            </section>
          ) : (
            <>
              {hasOpenedMessages && (
                <div hidden={page !== 'messages'}>
                  <RecordsPage
                    visible={page === 'messages'}
                    key={recordToOpen?.revision ?? 0}
                    canWrite={session.can_write}
                    settings={session.settings}
                    initialRecordID={recordToOpen?.id}
                    onBusyChange={setIsBusy}
                  />
                </div>
              )}
              {page === 'river' && (
                <section aria-label="River UI" className="space-y-4">
                  <div className="page-heading">
                    <div>
                      <h1>River UI</h1>
                      <p>Background jobs and recovery queues</p>
                    </div>
                    <a className="btn" href="/river/" target="_blank" rel="noreferrer">
                      Open separately <ArrowUpRight size={15} />
                    </a>
                  </div>
                  <iframe
                    title="River job console"
                    className="river-frame"
                    src="/river/"
                    onLoad={(event) => {
                      const doc = event.currentTarget.contentDocument;
                      if (!doc || doc.querySelector('#inspector-river-theme')) return;
                      const link = doc.createElement('link');
                      link.id = 'inspector-river-theme';
                      link.rel = 'stylesheet';
                      link.href = riverThemeUrl;
                      doc.head.append(link);
                    }}
                  />
                </section>
              )}
              {page === 'history' && (
                <HistoryPage settings={session.settings} onInspectRecord={inspectRecord} />
              )}
            </>
          )}
        </main>
      </div>
    </div>
  );
}

function currentPage(): Page {
  return pages.find(({ id }) => '#' + id === window.location.hash)?.id ?? 'messages';
}
