import { useCallback, useEffect, useMemo, useRef, useState } from "react"
import type { ReactNode } from "react"
import {
  Activity,
  ExternalLink,
  Gauge,
} from "lucide-react"
import { api, ApiError } from "../api"
import PerformancePanel from "../components/PerformancePanel"
import {
  ErrorBanner,
  LoadingBlock,
  PageHeader,
} from "../components/ui"
import type { MonitoringHealthResponse, MonitoringUrlsResponse } from "../types"
import { cn } from "../utils"
import { useAutoRefresh } from "../useAutoRefresh"
import {
  CartesianGrid,
  Line,
  LineChart,
  Legend,
  ResponsiveContainer,
  Tooltip,
  XAxis,
  YAxis,
} from "recharts"

const DEFAULT_URLS: MonitoringUrlsResponse = {
  grafana: "http://localhost:3000",
  prometheus: "http://localhost:9090",
  kafka_ui: "http://localhost:8088",
  kibana: "http://localhost:5601",
  pgadmin: "http://localhost:5050",
  minio_console: "http://localhost:9001",
  api: "http://localhost:8000",
}

type EmbedTab = { key: string; label: string; embedUrl: string; openUrl: string }

/**
 * Top-level tool tabs: the Grafana dashboard and the Prometheus views each
 * live in their own tab instead of being stacked one under the other, so the
 * operator lands directly on the tool they need.
 */
type ToolTab = "performance" | "grafana" | "prometheus"
const TOOL_TABS: { key: ToolTab; label: string }[] = [
  { key: "performance", label: "System performance" },
  { key: "grafana", label: "Grafana" },
  { key: "prometheus", label: "Prometheus" },
]

/**
 * Embeds go through the API's proxy (`/api/v1/monitoring/{tool}/...`) rather
 * than straight at Grafana/Prometheus.
 *
 * Grafana 13 sets `X-Frame-Options: deny` unconditionally and no longer honours
 * the `allow_embedding` setting, so pointing an iframe at :3000 is refused by
 * the browser with ERR_BLOCKED_BY_RESPONSE - the frame stays permanently blank.
 * The proxy strips the header. `token` is the short-lived embed token, because
 * an <iframe> cannot send an Authorization header.
 */
const EMBED_TABS = (proxy: string, token: string): EmbedTab[] => [
  {
    key: "overview",
    label: "Overview",
    embedUrl: `${proxy}/grafana/d/duka-overview?orgId=1&refresh=30s&kiosk&token=${token}`,
    openUrl: `${proxy}/grafana/d/duka-overview?orgId=1&token=${token}`,
  },
]

const ACCENTS = {
  grafana: {
    text: "text-orange-400",
    tabActive: "bg-orange-500/20 text-orange-300",
    linkHover: "hover:border-orange-500 hover:text-orange-300",
  },
} as const

function EmbedSection({
  icon,
  title,
  description,
  tabs,
  activeTab,
  onSelect,
  openLabel,
  provider,
  ready,
}: {
  icon: ReactNode
  title?: string
  description?: string
  tabs: EmbedTab[]
  activeTab: string | null
  onSelect: (key: string) => void
  openLabel: string
  provider: "grafana"
  /** False until the embed token is available, so a frame never loads without
   *  one (which would 401 the proxy and look like the tool is down). */
  ready: boolean
}) {
  const accent = ACCENTS[provider]
  const active = tabs.find((t) => t.key === activeTab)

  return (
    <section>
      {(title || description || tabs.length > 1) && (
        <div className="mb-4 flex flex-col gap-3 sm:flex-row sm:items-center sm:justify-between">
          <div>
            {title && (
              <h2 className="flex items-center gap-2 text-base font-semibold text-slate-100">
                {icon}
                {title}
              </h2>
            )}
            {description && <p className="mt-1 text-xs text-slate-500">{description}</p>}
          </div>
          {tabs.length > 1 && (
          <div className="inline-flex rounded-lg border border-slate-800 bg-slate-900 p-0.5">
            {tabs.map((tab) => (
              <button
                key={tab.key}
                type="button"
                onClick={() => onSelect(tab.key)}
                className={cn(
                  "cursor-pointer rounded-md px-3 py-1.5 text-xs font-medium transition",
                  activeTab === tab.key
                    ? accent.tabActive
                    : "text-slate-400 hover:text-slate-200",
                )}
              >
                {tab.label}
              </button>
            ))}
          </div>
          )}
        </div>
      )}

      {!ready ? (
        <div className="card p-10 text-center text-sm text-slate-500">
          Loading embedded {openLabel}...
        </div>
      ) : active ? (
        <div className="overflow-hidden rounded-xl border border-slate-800 bg-[#050b08]">
          <div className="flex items-center justify-between gap-2 border-b border-slate-800 px-4 py-2">
            <div className="flex items-center gap-2">
              {icon}
              <span className="text-sm font-medium text-slate-200">{active.label}</span>
              <span className="rounded-full border border-emerald-500/30 bg-emerald-500/10 px-2 py-0.5 text-[10px] font-medium text-emerald-400">
                as of {new Date().toLocaleTimeString()}
              </span>
            </div>
            <a
              href={active.openUrl}
              target="_blank"
              rel="noreferrer"
              className={cn(
                "inline-flex shrink-0 items-center gap-1.5 rounded-md border border-slate-700 bg-black px-2 py-1 text-[11px] font-medium text-slate-300 transition",
                accent.linkHover,
              )}
            >
              Open in {openLabel}
              <ExternalLink className="h-3 w-3" />
            </a>
          </div>
          <iframe
            key={active.key}
            src={active.embedUrl}
            title={active.label}
            className="h-[600px] w-full border-0"
            loading="lazy"
            referrerPolicy="no-referrer"
          />
        </div>
      ) : (
        <div className="card p-10 text-center text-sm text-slate-500">
          {openLabel} is not reachable. Check that its container is running.
        </div>
      )}

    </section>
  )
}

const PROMETHEUS_CHARTS = [
  {
    key: "requests",
    title: "API request rate",
    query: 'sum(rate(http_requests_total{job="duka-api"}[5m]))',
    unit: "req/s",
    color: "var(--chart-series-1)",
  },
  {
    key: "errors",
    title: "API 5xx error rate",
    query: '100 * sum(rate(http_requests_total{job="duka-api",status=~"5.."}[5m])) / clamp_min(sum(rate(http_requests_total{job="duka-api"}[5m])), 1e-9)',
    unit: "%",
    color: "var(--chart-series-4)",
  },
  {
    key: "latency",
    title: "API P95 latency",
    query: 'histogram_quantile(0.95, sum by (le) (rate(http_request_duration_seconds_bucket{job="duka-api"}[5m])))',
    unit: "s",
    color: "var(--chart-series-3)",
  },
  {
    key: "workers",
    title: "Worker throughput",
    query: "sum by (worker) (rate(worker_messages_consumed_total[5m]))",
    unit: "msg/s",
    color: "var(--chart-series-2)",
  },
] as const

interface PrometheusRangeResponse {
  status: "success" | "error"
  error?: string
  data?: {
    result?: {
      metric: Record<string, string>
      values: [number, string][]
    }[]
  }
}

interface PrometheusChartData {
  timestamp: number
  [series: string]: number
}

interface PrometheusChartResult {
  data: PrometheusChartData[]
  series: string[]
}

/**
 * Time windows for the Prometheus charts. A single fixed "last hour" window
 * shows fine-grained detail but hides trend: a slow memory climb or a weekly
 * traffic pattern is invisible in it. The longer windows widen the range and
 * coarsen the step so Prometheus returns a comparable number of points instead
 * of tens of thousands.
 *
 * Day/week/month are CALENDAR views, not rolling offsets: "This month" runs
 * from the 1st up to now, the way every monitoring UI frames a reporting
 * period. A trailing window (“now minus 30 days”) slides forward with every
 * refresh, so the same chart answers a different question each time it is
 * looked at and two dashboards opened an hour apart disagree about the same
 * month. Anchoring to the period boundary makes the view stable, comparable
 * and reproducible.
 *
 * The hour view stays a rolling 60 minutes on purpose: aligned to the clock it
 * would show only the sliver of time elapsed since the hour turned, which is
 * useless for incident triage.
 */
type PromRangeKey = "hour" | "day" | "week" | "month"

type CalendarPeriod = "day" | "week" | "month"

interface PromRange {
  key: PromRangeKey
  label: string
  /** Prometheus resolution, in seconds. */
  step: number
  /** Length of a rolling window, when `period` is absent. */
  seconds?: number
  /** Calendar period to run from its start up to now. */
  period?: CalendarPeriod
}

const PROM_RANGES: PromRange[] = [
  { key: "hour", label: "Last hour", seconds: 60 * 60, step: 60 },
  { key: "day", label: "Today", period: "day", step: 900 },
  { key: "week", label: "This week", period: "week", step: 3600 },
  { key: "month", label: "This month", period: "month", step: 10800 },
]

/**
 * Local midnight of the period containing `date`. Uses the browser's own clock
 * and timezone, so "today" means the day the person is actually in rather than
 * the day it is wherever the API happens to run.
 */
function periodStart(date: Date, period: CalendarPeriod): Date {
  const start = new Date(date)
  start.setHours(0, 0, 0, 0)
  if (period === "week") {
    // ISO week: Monday first. getDay() reports 0 for Sunday.
    start.setDate(start.getDate() - ((start.getDay() + 6) % 7))
  } else if (period === "month") {
    start.setDate(1)
  }
  return start
}

/**
 * Absolute `[start, end]` in seconds for a range.
 *
 * Resolved per query rather than per render, so a dashboard left open
 * overnight charts the new today instead of freezing the period it opened in,
 * and rolls over to the new month at midnight on its own.
 */
function rangeWindow(range: PromRange, now: Date): { start: number; end: number } {
  const end = Math.floor(now.getTime() / 1000)
  const start = range.period
    ? Math.floor(periodStart(now, range.period).getTime() / 1000)
    : end - (range.seconds ?? 0)
  return { start, end }
}

/** "12:05 → now" for the rolling hour, "Aug 1, 12:05 → now" for a period view. */
function windowCaption(range: PromRange, window: { start: number }): string {
  const from = new Date(window.start * 1000)
  const label =
    range.key === "hour"
      ? from.toLocaleTimeString([], { hour: "2-digit", minute: "2-digit" })
      : from.toLocaleString([], { month: "short", day: "numeric", hour: "2-digit", minute: "2-digit" })
  return `${label} \u2192 now`
}

const CHART_COLORS = [
  "var(--chart-series-1)",
  "var(--chart-series-2)",
  "var(--chart-series-3)",
  "var(--chart-series-4)",
  "var(--chart-series-5)",
]

function PrometheusOverview({ proxy, token }: { proxy: string; token: string }) {
  const [charts, setCharts] = useState<Record<string, PrometheusChartResult>>({})
  const [loading, setLoading] = useState(true)
  const [error, setError] = useState<string | null>(null)
  // Range is the long-term analytical view: hour for incident triage, day/week/
  // month for trend. Changing it refetches every chart at the matching step.
  const [range, setRange] = useState<PromRangeKey>("hour")

  const activeRange = PROM_RANGES.find((r) => r.key === range) ?? PROM_RANGES[0]

  // Resolved during render as well as in `load`: the caption must name the
  // window the charts below it were actually queried with.
  const activeWindow = rangeWindow(activeRange, new Date())

  const load = useCallback(async () => {
    if (!token) return
    // Resolved per query, so a page left open across midnight (or a month
    // boundary) charts the new period instead of freezing the old one.
    const win = rangeWindow(activeRange, new Date())
    const paramsFor = (query: string) => {
      const params = new URLSearchParams({
        query,
        start: String(win.start),
        end: String(win.end),
        step: String(activeRange.step),
        token,
      })
      return params.toString()
    }

    setLoading(true)
    try {
      const results = await Promise.all(PROMETHEUS_CHARTS.map(async (chart) => {
        const response = await fetch(
          `${proxy}/prometheus/api/v1/query_range?${paramsFor(chart.query)}`,
        )
        if (!response.ok) throw new Error(`Prometheus returned ${response.status}`)
        const payload = await response.json() as PrometheusRangeResponse
        if (payload.status !== "success" || !payload.data?.result) {
          throw new Error(payload.error || "Prometheus query failed")
        }

        const points = new Map<number, PrometheusChartData>()
        const series: string[] = []
        payload.data.result.forEach((result, index) => {
          const baseName = result.metric.worker || result.metric.endpoint || "value"
          const name = series.includes(baseName) ? `${baseName} ${index + 1}` : baseName
          series.push(name)
          result.values.forEach(([seconds, rawValue]) => {
            const timestamp = Number(seconds) * 1000
            const point = points.get(timestamp) ?? { timestamp }
            point[name] = Number(rawValue)
            points.set(timestamp, point)
          })
        })

        return [chart.key, {
          data: [...points.values()].sort((a, b) => a.timestamp - b.timestamp),
          series,
        }] as const
      }))

      setCharts(Object.fromEntries(results))
      setError(null)
    } catch (e) {
      setError(e instanceof Error ? e.message : "Could not load Prometheus charts.")
    } finally {
      setLoading(false)
    }
  }, [proxy, token, activeRange])

  useEffect(() => {
    void load()
  }, [load])
  useAutoRefresh({ load, intervalMs: 30_000, enabled: Boolean(token) })

  return (
    <section>
      <div className="mb-3 flex flex-wrap items-end justify-between gap-2">
        <div className="flex items-center gap-3">
          <label className="flex items-center gap-2 text-[11px] text-slate-500">
            
            <select
              value={range}
              onChange={(e) => setRange(e.target.value as PromRangeKey)}
              aria-label="Prometheus chart time range"
              title="Today, this week and this month run from the start of the period up to now; the hour view is the last 60 minutes"
              className="cursor-pointer rounded-md border border-slate-800 bg-slate-900/80 px-2 py-1.5 text-xs font-medium text-slate-300 focus:border-rose-500/50 focus:outline-none"
            >
              {PROM_RANGES.map((r) => (
                <option key={r.key} value={r.key}>
                  {r.label}
                </option>
              ))}
            </select>
          </label>
          <span className="font-mono text-[10px] text-slate-600" aria-live="polite">
            {windowCaption(activeRange, activeWindow)}
          </span>
          {error && <span className="text-xs text-rose-300">{error}</span>}
          <a
            href={`${proxy}/prometheus/graph?token=${encodeURIComponent(token)}`}
            target="_blank"
            rel="noreferrer"
            className="inline-flex items-center gap-1.5 text-xs font-medium text-slate-400 transition hover:text-rose-300"
          >
            Open Prometheus <ExternalLink className="h-3 w-3" />
          </a>
        </div>
      </div>

      <div className="grid grid-cols-1 gap-3 md:grid-cols-2">
        {PROMETHEUS_CHARTS.map((chart) => {
          const result = charts[chart.key]
          return (
            <article key={chart.key} className="rounded-lg border border-slate-800 bg-slate-950/60 p-3">
              <div className="mb-1 flex items-center justify-between gap-2">
                <h3 className="truncate text-xs font-semibold text-slate-200">{chart.title}</h3>
                <span className="shrink-0 text-[10px] text-slate-500">{chart.unit}</span>
              </div>
              <div className="h-[clamp(155px,calc((100vh-24rem)/2),245px)] min-h-[155px] w-full">
                {loading && !result ? (
                  <div className="flex h-full items-center justify-center text-xs text-slate-600">
                    Loading chart…
                  </div>
                ) : result?.data.length ? (
                  <ResponsiveContainer width="100%" height="100%">
                    <LineChart data={result.data} margin={{ top: 6, right: 8, bottom: 0, left: -18 }}>
                      <CartesianGrid stroke="var(--chart-grid)" strokeDasharray="3 3" vertical={false} />
                      <XAxis
                        dataKey="timestamp"
                        type="number"
                        domain={["dataMin", "dataMax"]}
                        tickFormatter={(value: number) =>
                          range === "hour"
                            ? new Date(value).toLocaleTimeString([], { hour: "2-digit", minute: "2-digit" })
                            : new Date(value).toLocaleString([], { month: "short", day: "numeric", hour: "2-digit", minute: "2-digit" })
                        }
                        tick={{ fill: "var(--chart-axis)", fontSize: 10 }}
                        tickLine={false}
                        axisLine={false}
                        minTickGap={28}
                      />
                      <YAxis
                        width={48}
                        tickFormatter={(value: number) => `${Number(value.toPrecision(2))}${chart.unit === "%" ? "%" : ""}`}
                        tick={{ fill: "var(--chart-axis)", fontSize: 10 }}
                        tickLine={false}
                        axisLine={false}
                        domain={[0, "auto"]}
                      />
                      <Tooltip
                        labelFormatter={(value) => new Date(Number(value)).toLocaleString()}
                        formatter={(value, name) => [`${Number(value).toPrecision(3)} ${chart.unit}`, name]}
                        contentStyle={{ background: "var(--chart-tooltip-bg)", border: "1px solid var(--chart-tooltip-border)", borderRadius: 6, fontSize: 11, color: "var(--chart-tooltip-text)" }}
                      />
                      {result.series.length > 1 && <Legend wrapperStyle={{ fontSize: 10 }} />}
                      {result.series.map((name, index) => (
                        <Line
                          key={name}
                          type="monotone"
                          dataKey={name}
                          name={name}
                          stroke={result.series.length === 1 ? chart.color : CHART_COLORS[index % CHART_COLORS.length]}
                          strokeWidth={1.8}
                          dot={false}
                          activeDot={{ r: 3 }}
                          connectNulls
                        />
                      ))}
                    </LineChart>
                  </ResponsiveContainer>
                ) : (
                  <div className="flex h-full items-center justify-center text-xs text-slate-600">
                    {loading ? "Refreshing…" : "No data for this range"}
                  </div>
                )}
              </div>
            </article>
          )
        })}
      </div>
    </section>
  )
}

function StatusDot({ status }: { status: string }) {
  const dot =
    status === "healthy"
      ? "bg-emerald-500"
      : status === "working"
        ? "bg-sky-400"
        : status === "disconnected"
          ? "bg-amber-500"
          : "bg-rose-500"
  const ping = status === "healthy" || status === "working"
  return (
    <span className="relative flex h-2 w-2">
      {ping && (
        <span className={cn(
          "absolute inline-flex h-full w-full animate-ping rounded-full opacity-60",
          status === "working" ? "bg-sky-400" : "bg-emerald-400",
        )} />
      )}
      <span className={cn("relative inline-flex h-2 w-2 rounded-full", dot)} />
    </span>
  )
}

export default function Monitoring() {
  const [health, setHealth] = useState<MonitoringHealthResponse | null>(null)
  const [urls, setUrls] = useState<MonitoringUrlsResponse | null>(null)
  const [loading, setLoading] = useState(true)
  const [error, setError] = useState<string | null>(null)
  // Seed Grafana's first view so its dashboard loads on the initial render.
  const [grafanaTab, setGrafanaTab] = useState<string | null>("overview")
  // Keep system performance and each monitoring tool on separate screens.
  const [toolTab, setToolTab] = useState<ToolTab>("performance")
  // Short-lived token that lets the <iframe> authenticate: an iframe cannot
  // send an Authorization header, so it rides in the query string instead.
  const [embedToken, setEmbedToken] = useState<string>("")
  const tokenTimer = useRef<number | null>(null)

  /**
   * Fetch the embed token on its own schedule, NOT inside the 5s poll.
   *
   * The token is part of every iframe `src`, so re-minting it on each poll
   * changes the src and makes React tear down and re-create the frame. That
   * reloads the whole dashboard every few seconds, aborts every in-flight
   * request (ERR_ABORTED in the network log), and defeats the `refresh=30s`
   * the dashboard itself is configured with.
   *
   * Instead the token is minted once and refreshed only when it is close to
   * expiring, which is rare enough to be invisible.
   */
  const refreshEmbedToken = useCallback(async () => {
    try {
      const { token, expires_in } = await api.getMonitoringEmbedToken()
      setEmbedToken(token)
      // Renew at 80% of the token's life: enough margin for a slow dashboard
      // load to finish before the token it was rendered with expires.
      tokenTimer.current = window.setTimeout(
        () => void refreshEmbedToken(),
        Math.max(30_000, (expires_in * 0.8) * 1000),
      )
    } catch {
      // Without a token the embeds cannot load; retry shortly rather than
      // leaving the page permanently broken.
      tokenTimer.current = window.setTimeout(() => void refreshEmbedToken(), 15_000)
    }
  }, [])

  const load = useCallback(async () => {
    let healthData: MonitoringHealthResponse | null = null
    let urlsData: MonitoringUrlsResponse = DEFAULT_URLS

    try {
      healthData = await api.getMonitoringHealth()
      setError(null)
    } catch (e) {
      setError(
        e instanceof ApiError && e.status === 403
          ? "Admin access required to view monitoring."
          : e instanceof Error
            ? e.message
            : "Failed to load monitoring data",
      )
    }

    try {
      urlsData = (await api.getMonitoringUrls()) ?? DEFAULT_URLS
    } catch {
      urlsData = DEFAULT_URLS
    }

    if (healthData) setHealth(healthData)
    setUrls(urlsData)
    setLoading(false)

  }, [])

  useEffect(() => {
    void load()
  }, [load])

  // The token has its own lifetime, deliberately outside the poll loop.
  useEffect(() => {
    void refreshEmbedToken()
    return () => {
      if (tokenTimer.current) window.clearTimeout(tokenTimer.current)
    }
  }, [refreshEmbedToken])

  // Build the Grafana embed URL from the token. Its iframe src stays stable
  // between health polls and the dashboard is not needlessly reloaded.
  const proxy = api.monitoringProxyBase()
  const grafanaTabs = useMemo(() => EMBED_TABS(proxy, embedToken), [proxy, embedToken])

  // Service health changes on its own; poll rather than ask the user to.
  useAutoRefresh({ load })

  return (
    <div>
      <PageHeader
        title="Monitoring"
      />

      {error && (
        <div className="mb-6">
          <ErrorBanner message={error} onRetry={() => void load()} />
        </div>
      )}

      <section
        aria-label="Infrastructure health"
        className="mb-5 overflow-x-auto rounded-lg border border-slate-800 bg-slate-950/60"
      >
        <div className="flex min-w-max items-center gap-4 px-3 py-2.5">
          <span className="flex items-center gap-2 text-xs font-semibold text-slate-200">
            <Activity className="h-4 w-4 text-emerald-400" />
            Infrastructure
          </span>
          {health?.services.map((svc) => (
            <span key={svc.name} className="flex items-center gap-1.5 border-l border-slate-800 pl-3" title={svc.url}>
              <StatusDot status={svc.status} />
              <span className="text-xs text-slate-300">{svc.name}</span>
              <span
                className={cn(
                  "text-[10px] capitalize",
                  svc.status === "healthy"
                    ? "text-emerald-400"
                    : svc.status === "disconnected"
                      ? "text-amber-400"
                      : "text-rose-400",
                )}
              >
                {svc.status}
              </span>
            </span>
          ))}
          {health ? (
            <span className="border-l border-slate-800 pl-3 text-xs text-slate-500">
              {health.healthy}/{health.total} healthy
              {health.unhealthy > 0 && <span className="text-rose-400"> · {health.unhealthy} down</span>}
            </span>
          ) : (
            <span className="text-xs text-slate-500">Checking services…</span>
          )}
        </div>
      </section>

      {health && (
        <section aria-label="Worker health" className="mb-5 rounded-lg border border-slate-800 bg-slate-950/60">
          <div className="flex items-center justify-between border-b border-slate-800 px-3 py-2.5">
            <h2 className="text-xs font-semibold text-slate-200">Workers</h2>
            <span className="text-xs text-slate-500">
              {health.workers.filter((worker) => worker.status === "healthy" || worker.status === "working").length}/{health.workers.length} ready
              {health.workers.some((worker) => worker.status === "working") && (
                <span className="ml-2 text-sky-400">
                  · {health.workers.filter((worker) => worker.status === "working").length} working
                </span>
              )}
            </span>
          </div>
          <div className="grid grid-cols-2 gap-1.5 p-2.5 sm:grid-cols-4">
            {health.workers.map((worker) => (
              <div
                key={worker.name}
                className="flex min-w-0 items-center gap-2 rounded border border-slate-800/70 bg-slate-900/40 px-2 py-1.5"
                title={worker.url}
              >
                <StatusDot status={worker.status} />
                <span className="min-w-0 flex-1 truncate text-xs text-slate-300">{worker.name}</span>
                <span
                  className={cn(
                    "text-[10px] capitalize",
                    worker.status === "healthy"
                      ? "text-emerald-400"
                      : worker.status === "working"
                        ? "text-sky-400"
                        : worker.status === "disconnected"
                          ? "text-amber-400"
                          : "text-rose-400",
                  )}
                >
                  {worker.status === "healthy" ? "ready" : worker.status}
                </span>
                {worker.status === "working" && (
                  <span className="shrink-0 text-[10px] text-slate-500">
                    {worker.active_tasks ?? 1} active
                  </span>
                )}
              </div>
            ))}
          </div>
        </section>
      )}

      {loading && !health ? (
        <LoadingBlock label="Checking infrastructure..." />
      ) : (
        <>
          <nav
            aria-label="Monitoring views"
            className="mb-6 flex flex-wrap gap-1 border-b border-slate-800"
          >
            {TOOL_TABS.map((tab) => (
              <button
                key={tab.key}
                type="button"
                onClick={() => setToolTab(tab.key)}
                aria-current={toolTab === tab.key ? "page" : undefined}
                className={cn(
                  "flex cursor-pointer items-center gap-2 border-b-2 px-4 py-3 text-sm font-medium transition",
                  toolTab === tab.key
                    ? tab.key === "grafana"
                      ? "border-orange-400 text-orange-300"
                      : tab.key === "prometheus"
                        ? "border-rose-400 text-rose-300"
                        : "border-emerald-400 text-emerald-300"
                    : "border-transparent text-slate-400 hover:text-slate-200",
                )}
              >
                {tab.key === "grafana" ? (
                  <Gauge className="h-4 w-4" />
                ) : (
                  <Activity className="h-4 w-4" />
                )}
                {tab.label}
              </button>
            ))}
          </nav>

          {toolTab === "performance" && (
            <>
          {/* Crawler latency/reliability, kept first so the most actionable
              figures are visible without scrolling. */}
          <section className="mb-8">
            <PerformancePanel />
          </section>

          {/* Monitoring tool quick links */}
          <section className="mb-8">
            <h2 className="mb-4 flex items-center gap-2 text-base font-semibold text-slate-100">
              <ExternalLink className="h-5 w-5 text-sky-400" />
              Monitoring tools
            </h2>
            {urls && (
              <div className="flex flex-wrap gap-3">
                {[
                  { label: "Kafka UI", url: urls.kafka_ui },
                  { label: "Kibana", url: urls.kibana },
                  { label: "pgAdmin", url: urls.pgadmin },
                  { label: "MinIO Console", url: urls.minio_console },
                ].map((tool) => (
                  <a
                    key={tool.label}
                    href={tool.url}
                    target="_blank"
                    rel="noreferrer"
                    className="inline-flex items-center gap-2 rounded-lg border border-slate-700 bg-slate-900 px-3 py-2 text-sm font-medium text-slate-200 transition hover:border-sky-500 hover:text-sky-300"
                  >
                    {tool.url.includes("3000") && <Gauge className="h-4 w-4 text-orange-400" />}
                    {tool.url.includes("9090") && <Activity className="h-4 w-4 text-rose-400" />}
                    {tool.label}
                    <ExternalLink className="h-3.5 w-3.5 text-slate-500" />
                  </a>
                ))}
              </div>
            )}
          </section>
            </>
          )}

          {toolTab === "grafana" && (
            <div className="mb-10">
              <EmbedSection
                icon={<Gauge className="h-5 w-5 text-orange-400" />}
                tabs={grafanaTabs}
                activeTab={grafanaTab}
                onSelect={setGrafanaTab}
                openLabel="Grafana"
                provider="grafana"
                ready={Boolean(embedToken)}
              />
            </div>
          )}

          {toolTab === "prometheus" && <PrometheusOverview proxy={proxy} token={embedToken} />}

        </>
      )}
    </div>
  )
}