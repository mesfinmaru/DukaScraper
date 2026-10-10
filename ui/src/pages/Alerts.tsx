/**
 * Alerts — the high-severity (4/5) intelligence feed.
 *
 * Two behaviours here are the reason this is not just a filtered table:
 *
 *  1. The badge clears as you read. Scrolling to the end of the list marks
 *     everything above the fold read, because the operator has demonstrably
 *     seen it; leaving a badge that only clears via an explicit "mark all"
 *     button trains people to ignore it.
 *
 *  2. Unread rows stay visually loud until acted on, and read ones recede. An
 *     alert feed that looks identical whether or not you have triaged it gives
 *     no signal about what still needs attention.
 */
import { useCallback, useEffect, useRef, useState } from "react"
import { Link, useSearchParams } from "react-router-dom"
import { AlertTriangle, BellRing, Check, ChevronDown, ChevronRight, ExternalLink, Loader2, Radio, ShieldAlert, Zap } from "lucide-react"
import { api } from "../api"
import { useAuth } from "../config"
import { DEFAULT_REFRESH_MS, useAutoRefresh } from "../useAutoRefresh"
import type { AlertRow, PrometheusAlertsResponse } from "../types"
import { EmptyState, ErrorBanner, LoadingBlock, PageHeader } from "../components/ui"
import { cn } from "../utils"

// Partial-list page size. 100 is the console floor for these lists: the alert
// feed is meant to be scanned, and a 25-row page meant hitting load-more
// repeatedly to see a single day of incidents.
const PAGE_SIZE = 100

const LOAD_MORE_MARGIN_PX = 120

// Counters and priority markers on this page are red-by-design: an alert is
// something that needs attention, and the red family reads that way at a
// glance. System incidents use a lighter red than critical so the two remain
// tellable apart without leaving the red palette.
const PRIORITY_STYLES: Record<string, string> = {
  critical: "border-rose-500/50 bg-rose-500/15 text-rose-300",
  high: "border-amber-500/50 bg-amber-500/15 text-amber-300",
  system: "border-rose-400/50 bg-rose-400/15 text-rose-700",
  low: "border-slate-600 bg-slate-800/60 text-slate-400",
}

function SeverityPill({ severity, priority, code, label }: { severity: number; priority: string; code?: string; label?: string }) {
  // Professional incident-priority presentation ("P1 · Critical", ITIL/
  // PagerDuty convention) instead of a bare n/5 score. Falls back to the
  // legacy word label when the code is absent (older cached payloads).
  const text = code ? `${code} · ${label ?? ""}`.trim() : priority.toUpperCase()
  return (
    <span
      className={cn(
        "inline-flex items-center gap-1 rounded-full border px-2 py-0.5 text-[11px] font-semibold uppercase tracking-wide",
        PRIORITY_STYLES[priority] ?? PRIORITY_STYLES.low,
      )}
      title={`Incident priority ${text} (internal severity ${severity})`}
    >
      <ShieldAlert className="h-3 w-3" />
      {text}
    </span>
  )
}

/**
 * How many times a crash signature has fired.
 *
 * Rendered only above 1 — an "x1" badge is noise, and the number that matters
 * is the one that tells an operator this is not a one-off. Kept next to the
 * title rather than buried in metadata because it is the single most
 * load-bearing fact on a system card: one crash is an incident, twelve is a
 * pattern that will not go away on its own.
 */
function OccurrenceBadge({ count }: { count: number }) {
  if (count <= 1) return null
  return (
    <span
      className={cn(
        "inline-flex items-center gap-1 rounded-full border px-2 py-0.5 text-[11px] font-bold",
        count >= 10
          ? "border-rose-500/60 bg-rose-500/20 text-rose-700"
          : "border-amber-500/50 bg-amber-500/15 text-amber-700",
      )}
      title={`This failure has occurred ${count} times`}
    >
      <Zap className="h-3 w-3" />x{count}
    </span>
  )
}

function timeAgo(iso: string | null): string {
  if (!iso) return ""
  const then = new Date(iso.endsWith("Z") ? iso : `${iso}Z`).getTime()
  if (Number.isNaN(then)) return iso
  const seconds = Math.max(0, Math.floor((Date.now() - then) / 1000))
  if (seconds < 60) return "just now"
  const minutes = Math.floor(seconds / 60)
  if (minutes < 60) return `${minutes}m ago`
  const hours = Math.floor(minutes / 60)
  if (hours < 24) return `${hours}h ago`
  return `${Math.floor(hours / 24)}d ago`
}

export default function Alerts() {
  const { session } = useAuth()
  const [params] = useSearchParams()
  const focusId = params.get("alert")

  const [rows, setRows] = useState<AlertRow[]>([])
  const [total, setTotal] = useState(0)
  const [offset, setOffset] = useState(0)
  const [alertType, setAlertType] = useState<"all" | "threat" | "system">(
    session?.user.role === "admin" ? "all" : "threat",
  )
  const [unreadOnly, setUnreadOnly] = useState(false)
  const [loading, setLoading] = useState(true)
  const [loadingMore, setLoadingMore] = useState(false)
  const [error, setError] = useState<string | null>(null)
  const [marking, setMarking] = useState(false)
  const [markingIds, setMarkingIds] = useState<Set<string>>(new Set())
  // Unread counts per kind, so each tab can carry its own badge. A single
  // combined number would leave the reader guessing which kind is waiting.
  const [counts, setCounts] = useState<{ threat: number; system: number }>({
    threat: 0,
    system: 0,
  })
  /**
   * Prometheus' own alert pipeline (firing + pending), shown to admins with
   * full detail: rule name, state, severity label, annotations and the live
   * metric value. This is the monitoring system's own view of system health —
   * far richer than an arbitrary n/5 rank.
   */
  const [promAlerts, setPromAlerts] = useState<PrometheusAlertsResponse | null>(null)
  const [promOpen, setPromOpen] = useState(true)

  const loadCounts = useCallback(async () => {
    try {
      const data = await api.getUnreadAlerts()
      setCounts({ threat: data.threat, system: data.system })
    } catch {
      // Keep the last known counts rather than flashing the badges to zero.
    }
  }, [])

  const loadPromAlerts = useCallback(async () => {
    // Admin-only endpoint; quietly skip for everyone else.
    if (session?.user.role !== "admin") return
    try {
      setPromAlerts(await api.getPrometheusAlerts())
    } catch {
      // Keep the last successful alert snapshot during a transient outage.
    }
  }, [session])

  const listRef = useRef<HTMLDivElement>(null)

  const fetchPage = useCallback(
    async (nextOffset: number, replace: boolean) => {
      const data = await api.getAlerts({
        alert_type: alertType,
        limit: PAGE_SIZE,
        offset: nextOffset,
        unread_only: unreadOnly,
      })
      setTotal(data.total)
      setOffset(nextOffset)
      setRows((prev) => (replace ? data.alerts : [...prev, ...data.alerts]))
      return data.alerts
    },
    [alertType, unreadOnly],
  )

  const load = useCallback(async () => {
    try {
      await fetchPage(0, true)
      setError(null)
    } catch (e) {
      setError(e instanceof Error ? e.message : "Could not load alerts")
    } finally {
      setLoading(false)
    }
  }, [fetchPage])

  useAutoRefresh({ load, intervalMs: DEFAULT_REFRESH_MS })
  useAutoRefresh({ load: loadCounts, intervalMs: DEFAULT_REFRESH_MS })
  // Admin-only: Prometheus alert detail refreshes on the same cadence.
  useAutoRefresh({ load: loadPromAlerts, intervalMs: DEFAULT_REFRESH_MS })

  useEffect(() => {
    setLoading(true)
    setOffset(0)
    void load()
  }, [load])

  useEffect(() => {
    void loadCounts()
  }, [loadCounts])

  useEffect(() => {
    void loadPromAlerts()
  }, [loadPromAlerts])

  const loadMore = async () => {
    if (loadingMore || offset + rows.length >= total) return
    setLoadingMore(true)
    try {
      await fetchPage(offset + rows.length, false)
      setError(null)
    } catch (e) {
      setError(e instanceof Error ? e.message : "Could not load more alerts")
    } finally {
      setLoadingMore(false)
    }
  }

  const markOneRead = useCallback(async (alertId: string) => {
    const alert = rows.find((row) => row.alert_id === alertId)
    if (!alert || alert.read || markingIds.has(alertId)) return
    setMarkingIds((prev) => new Set(prev).add(alertId))
    setRows((prev) => prev.map((row) => row.alert_id === alertId ? { ...row, read: true } : row))
    try {
      await api.markAlertRead(alertId)
      await loadCounts()
    } catch (e) {
      setRows((prev) => prev.map((row) => row.alert_id === alertId ? { ...row, read: false } : row))
      setError(e instanceof Error ? e.message : "Could not mark this alert read")
    } finally {
      setMarkingIds((prev) => {
        const next = new Set(prev)
        next.delete(alertId)
        return next
      })
    }
  }, [loadCounts, markingIds, rows])

  const onScroll = useCallback(() => {
    const el = listRef.current
    if (!el) return
    const remaining = el.scrollHeight - el.scrollTop - el.clientHeight
    if (remaining <= LOAD_MORE_MARGIN_PX) {
      if (offset + rows.length < total) void loadMore()
    }
  }, [loadMore, offset, rows.length, total])

  const markAll = async () => {
    setMarking(true)
    try {
      await api.markAllAlertsRead()
      setRows((prev) => prev.map((r) => ({ ...r, read: true })))
      await Promise.all([load(), loadCounts()])
    } catch (e) {
      setError(e instanceof Error ? e.message : "Could not clear alerts")
    } finally {
      setMarking(false)
    }
  }

  const unreadCount = rows.filter((r) => !r.read).length
  const isAdmin = session?.user.role === "admin"
  const alertTabs: Array<"all" | "threat" | "system"> = isAdmin
    ? ["all", "threat", "system"]
    : ["threat"]
  // "All" counts both kinds; each specific tab counts only its own. A non-admin
  // never sees the System tab, and their system count is 0 from the server, so
  // there is no badge that points at a feed they cannot open.
  const tabCounts: Record<"all" | "threat" | "system", number> = {
    all: counts.threat + counts.system,
    threat: counts.threat,
    system: counts.system,
  }
  const tabLabels: Record<"all" | "threat" | "system", string> = {
    all: "All alerts",
    threat: "Threat alerts",
    system: "System incidents",
  }

  return (
    <div>
      <PageHeader
        title="Alerts"
        actions={
          <>
            <button
              type="button"
              onClick={() => setUnreadOnly((v) => !v)}
              className={cn(
                "cursor-pointer rounded-md border px-3 py-1.5 text-xs font-medium transition",
                unreadOnly
                  ? "border-indigo-500/60 bg-indigo-500/15 text-indigo-300"
                  : "border-slate-700 bg-slate-900/60 text-slate-300 hover:border-slate-500",
              )}
            >
              {unreadOnly ? "Show all" : "Unread only"}
            </button>
            <button
              type="button"
              onClick={() => void markAll()}
              disabled={marking || unreadCount === 0}
              title="Clear the unread badge"
              className="inline-flex cursor-pointer items-center gap-1.5 rounded-md border border-slate-700 bg-slate-900/60 px-3 py-1.5 text-xs font-medium text-slate-300 transition hover:border-slate-500 disabled:cursor-not-allowed disabled:opacity-40"
            >
              Mark all read
            </button>
          </>
        }
      />

      <div className="mb-4 flex flex-wrap items-center gap-1 rounded-lg border border-slate-800 bg-slate-950/70 p-1">
        {alertTabs.map((type) => {
          const badge = tabCounts[type]
          const active = alertType === type
          return (
            <button
              key={type}
              type="button"
              onClick={() => setAlertType(type)}
              className={cn(
                "inline-flex cursor-pointer items-center gap-2 rounded-md px-3 py-1.5 text-xs font-semibold transition",
                active
                  ? type === "system"
                      ? "bg-rose-400/15 text-rose-700"
                    : "bg-rose-500/15 text-rose-300"
                  : "text-slate-500 hover:bg-white/5 hover:text-slate-300",
              )}
            >
              {type === "system" && <Radio className="h-3.5 w-3.5" />}
              {type === "threat" && <BellRing className="h-3.5 w-3.5" />}
              {tabLabels[type]}
              {badge > 0 && (
                <span
                  className={cn(
                    "rounded-full px-1.5 py-0.5 text-[10px] font-bold text-white",
                    type === "system" ? "bg-rose-600" : "bg-rose-500/90",
                  )}
                >
                  {badge > 99 ? "99+" : badge}
                </span>
              )}
            </button>
          )
        })}
      </div>

      {/* Admin-only: Prometheus' own alert pipeline, in full professional
          detail — rule name, state, severity label, annotations, live value.
          This is the monitoring system's view of system health rather than an
          internally-ranked score. */}
      {isAdmin && alertType === "system" && promAlerts && promAlerts.available && (
        <section className="mb-4 rounded-lg border border-slate-800 bg-slate-950/70">
          <button
            type="button"
            onClick={() => setPromOpen((v) => !v)}
            aria-expanded={promOpen}
            className="flex w-full cursor-pointer items-center justify-between gap-2 px-4 py-2.5 text-left"
          >
            <span className="flex items-center gap-2 text-xs font-semibold uppercase tracking-wide text-slate-300">
              <Radio className="h-3.5 w-3.5 text-rose-400" />
              Prometheus alerts
              {typeof promAlerts.firing === "number" && promAlerts.firing > 0 ? (
                <span className="rounded-full bg-rose-500/90 px-1.5 py-0.5 text-[10px] font-bold text-white">
                  {promAlerts.firing} firing
                </span>
              ) : (
                <span className="rounded-full bg-emerald-500/20 px-1.5 py-0.5 text-[10px] font-semibold text-emerald-300">
                  none firing
                </span>
              )}
            </span>
            {promOpen ? (
              <ChevronDown className="h-4 w-4 text-slate-500" />
            ) : (
              <ChevronRight className="h-4 w-4 text-slate-500" />
            )}
          </button>
          {promOpen && (
            <div className="space-y-2 border-t border-slate-800 p-3">
              {promAlerts.alerts.length === 0 ? (
                <p className="px-1 text-xs text-slate-500">
                  No Prometheus alerts are firing or pending — every recording
                  rule is inside its threshold.
                </p>
              ) : (
                promAlerts.alerts.map((pa, i) => {
                  const firing = pa.state === "firing"
                  return (
                    <article
                      key={`${pa.name}-${i}`}
                      className={cn(
                        "rounded-md border p-3",
                        firing
                          ? "border-rose-500/40 bg-rose-950/20"
                          : "border-amber-500/30 bg-amber-950/10",
                      )}
                    >
                      <div className="flex flex-wrap items-center gap-2">
                        <span
                          className={cn(
                            "rounded-full border px-2 py-0.5 text-[10px] font-bold uppercase tracking-wide",
                            firing
                              ? "border-rose-500/60 bg-rose-500/15 text-rose-300"
                              : "border-amber-500/50 bg-amber-500/15 text-amber-300",
                          )}
                        >
                          {pa.state || "unknown"}
                        </span>
                        {pa.severity && (
                          <span className="rounded-full border border-slate-700 px-2 py-0.5 text-[10px] font-semibold uppercase text-slate-300">
                            {pa.severity}
                          </span>
                        )}
                        <span className="text-sm font-semibold text-slate-100">{pa.name}</span>
                        {pa.active_at && (
                          <span className="text-[11px] text-slate-500">
                            active since {timeAgo(pa.active_at.slice(0, 19))}
                          </span>
                        )}
                        {pa.value !== null && pa.value !== undefined && (
                          <span className="rounded bg-slate-800/80 px-1.5 py-0.5 font-mono text-[11px] text-slate-300">
                            value {pa.value}
                          </span>
                        )}
                      </div>
                      {pa.summary && (
                        <p className="mt-1.5 text-sm text-slate-200">{pa.summary}</p>
                      )}
                      {pa.description && (
                        <p className="mt-1 text-xs leading-relaxed text-slate-400">{pa.description}</p>
                      )}
                      {Object.keys(pa.labels).length > 0 && (
                        <div className="mt-2 flex flex-wrap gap-1">
                          {Object.entries(pa.labels)
                            .filter(([k]) => k !== "alertname" && k !== "severity")
                            .map(([k, v]) => (
                              <span
                                key={k}
                                className="rounded bg-slate-800/80 px-1.5 py-0.5 font-mono text-[10px] text-slate-400"
                              >
                                {k}={v}
                              </span>
                            ))}
                        </div>
                      )}
                    </article>
                  )
                })
              )}
            </div>
          )}
        </section>
      )}
      {isAdmin && alertType === "system" && promAlerts && !promAlerts.available && (
        <p className="mb-4 rounded-md border border-rose-500/40 bg-rose-950/30 px-3 py-2 text-sm font-medium text-rose-200">
          {promAlerts.error}
        </p>
      )}

      {error && <ErrorBanner message={error} onRetry={() => void load()} />}

      <div className="mb-3 flex items-center justify-between text-xs text-slate-500">
        <span>
          {loading ? "Loading alerts…" : `${rows.length} of ${total} alert${total === 1 ? "" : "s"}`}
        </span>
        {unreadCount > 0 && (
          <span className="inline-flex items-center gap-1 text-rose-400">
            <AlertTriangle className="h-3.5 w-3.5" />
            {unreadCount} unread in view
          </span>
        )}
      </div>

      <div
        ref={listRef}
        onScroll={onScroll}
        className="max-h-[70vh] space-y-2 overflow-y-auto pr-1"
      >
        {loading ? (
          <LoadingBlock label="Loading alerts" />
        ) : rows.length === 0 ? (
          <EmptyState
            icon={alertType === "system" ? <Radio className="h-8 w-8" /> : <BellRing className="h-8 w-8" />}
            title={unreadOnly ? "No unread alerts" : alertType === "system" ? "No system incidents" : alertType === "threat" ? "No threat alerts" : "No alerts"}
          />
        ) : (
          rows.map((a) => (
            <article
              key={a.alert_id}
              className={cn(
                "rounded-lg border border-l-4 p-4 transition",
                a.alert_type === "system"
                  ? "border-rose-400/35 border-l-rose-400 bg-rose-950/10"
                  : "border-rose-500/30 border-l-rose-500 bg-slate-900/50",
                a.alert_id === focusId && "ring-2 ring-amber-400/60",
                // A resolved outage is history, not an open incident — it must
                // not keep shouting for attention after the dependency is back.
                a.resolved_at && "border-emerald-500/40 border-l-emerald-500 bg-emerald-950/10 opacity-80",
              )}
              id={`alert-${a.alert_id}`}
            >
              <div className="flex flex-wrap items-start justify-between gap-2">
                <div className="min-w-0 flex-1">
                  <div className="flex flex-wrap items-center gap-2">
                    <SeverityPill severity={a.severity} priority={a.priority} code={a.priority_code} label={a.priority_label} />
                    <span className="text-[11px] font-semibold uppercase tracking-wide text-slate-400">
                      {a.alert_type === "system" ? "System incident" : "Threat alert"}
                    </span>
                    <OccurrenceBadge count={a.occurrence_count} />
                    {a.resolved_at && (
                      <span className="inline-flex items-center gap-1 rounded-full border border-emerald-500/40 bg-emerald-500/10 px-2 py-0.5 text-[11px] font-semibold text-emerald-300">
                        Resolved {timeAgo(a.resolved_at)}
                      </span>
                    )}
                    <span className="text-[11px] font-medium uppercase tracking-wide text-slate-500">
                      {a.category.replace(/_/g, " ") || "uncategorised"}
                    </span>
                    {a.language && (
                      <span className="text-[11px] uppercase text-slate-500">{a.language}</span>
                    )}
                    {!a.read && (
                      <span className="rounded-full bg-rose-500/20 px-1.5 py-0.5 text-[10px] font-semibold uppercase text-rose-300">
                        new
                      </span>
                    )}
                  </div>
                  <h2 className="mt-1.5 text-sm font-semibold text-slate-100">
                    {a.title || a.url}
                  </h2>
                  {a.alert_type === "system" ? (
                    <details className="group mt-3 border-l border-rose-400/50 pl-3">
                      <summary className="cursor-pointer text-xs font-medium text-rose-700 hover:text-rose-600">
                        Incident details
                      </summary>
                      <p className="mt-2 max-w-4xl break-words text-sm leading-relaxed text-slate-400">
                        {a.short_summary}
                      </p>
                    </details>
                  ) : (
                    <div className="mt-3 border-l border-rose-500/50 pl-3">
                      <p className="line-clamp-3 text-sm leading-relaxed text-slate-200">
                        {a.short_summary}
                      </p>
                    </div>
                  )}
                </div>
                <div className="flex shrink-0 items-start gap-2">
                  <span
                    className="text-right text-[11px] text-slate-500"
                    title={
                      a.occurrence_count > 1 && a.last_occurrence_at
                        ? `First seen ${timeAgo(a.created_at)} · last seen ${timeAgo(a.last_occurrence_at)}`
                        : undefined
                    }
                  >
                    {timeAgo(a.occurrence_count > 1 ? a.last_occurrence_at : a.created_at)}
                    {a.occurrence_count > 1 && a.created_at && a.last_occurrence_at && (
                      <span className="mt-0.5 block text-[10px] text-slate-500">
                        first seen {timeAgo(a.created_at)}
                      </span>
                    )}
                  </span>
                  <button
                    type="button"
                    onClick={() => void markOneRead(a.alert_id)}
                    disabled={a.read || markingIds.has(a.alert_id)}
                    title={a.read ? "Already read" : "Mark this alert as read"}
                    aria-label={a.read ? `Alert ${a.alert_id} is read` : `Mark alert ${a.alert_id} as read`}
                    className={cn(
                      "inline-flex h-7 w-7 cursor-pointer items-center justify-center rounded-md border transition disabled:cursor-default",
                      a.read
                        ? "border-emerald-500/30 bg-emerald-500/10 text-emerald-600"
                        : "border-slate-600 bg-slate-900/60 text-slate-300 hover:border-emerald-500/50 hover:bg-emerald-500/10 hover:text-emerald-600",
                    )}
                  >
                    {markingIds.has(a.alert_id) ? (
                      <Loader2 className="h-3.5 w-3.5 animate-spin" />
                    ) : a.read ? (
                      <span className="relative block h-3.5 w-4" aria-hidden="true">
                        <Check className="absolute left-0 top-0 h-3.5 w-3.5" />
                        <Check className="absolute left-1 top-0 h-3.5 w-3.5" />
                      </span>
                    ) : (
                      <Check className="h-3.5 w-3.5" />
                    )}
                  </button>
                </div>
              </div>

              {a.entities.length > 0 && (
                <div className="mt-2 flex flex-wrap gap-1">
                  {a.entities.slice(0, 12).map((e) => (
                    <span
                      key={e}
                      className="rounded bg-slate-800/80 px-1.5 py-0.5 text-[11px] text-slate-400"
                    >
                      {e}
                    </span>
                  ))}
                  {a.entities.length > 12 && (
                    <span className="text-[11px] text-slate-500">+{a.entities.length - 12} more</span>
                  )}
                </div>
              )}

              <div className="mt-2 flex flex-wrap items-center gap-3 text-[11px] text-slate-500">
                <a
                  href={a.url}
                  target="_blank"
                  rel="noreferrer noopener"
                  className="inline-flex items-center gap-1 text-slate-400 hover:text-rose-300"
                >
                  <ExternalLink className="h-3 w-3" />
                  Source
                </a>
                {a.job_id && (
                  <>
                    <Link
                      to={`/jobs/${a.job_id}/articles`}
                      className="text-slate-400 hover:text-rose-300"
                    >
                      Job articles
                    </Link>
                    <span className="font-mono text-slate-500">{a.job_id}</span>
                  </>
                )}
                {a.alert_type === "system" && a.occurrence_count > 1 && (
                  <span
                    className="text-slate-500"
                    title="Each occurrence was recorded separately in the crawl log."
                  >
                    Last job affected
                  </span>
                )}
                {a.analysis_source !== "llm" && a.alert_type === "threat" && (
                  <span
                    className="rounded border border-amber-500/40 bg-amber-500/10 px-1.5 py-0.5 text-amber-400"
                    title="This label came from the rule-based fallback, not the model"
                  >
                    heuristic ({a.analysis_source})
                  </span>
                )}
              </div>
            </article>
          ))
        )}

        {!loading && offset + rows.length < total && (
          <div className="flex justify-center py-3">
            <button
              type="button"
              onClick={() => void loadMore()}
              disabled={loadingMore}
              className="cursor-pointer rounded-md border border-slate-700 bg-slate-900/60 px-4 py-1.5 text-xs font-medium text-slate-300 transition hover:border-slate-500 disabled:opacity-50"
            >
              {loadingMore ? "Loading…" : `Load ${Math.min(PAGE_SIZE, total - rows.length)} more`}
            </button>
          </div>
        )}
      </div>
    </div>
  )
}