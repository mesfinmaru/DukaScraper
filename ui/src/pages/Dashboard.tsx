import { useCallback, useEffect, useMemo, useState } from "react"
import type { ReactNode } from "react"
import { Link } from "react-router-dom"
import {
  CheckCircle2,
  ChevronRight,
  CircleX,
  Clock3,
  Rocket,
  Search,
  ShieldAlert,
  Waypoints,
} from "lucide-react"
import { PieChart, Pie, Cell, Tooltip } from "recharts"
import { SeverityTrendChart } from "../components/SeverityTrendChart"
import { api } from "../api"
import { useAuth } from "../config"
import { JOB_STATUSES } from "../types"
import type { ThreatAnalyticsResponse, UserJobsResponse } from "../types"
import { cn, formatNumber, relativeTime } from "../utils"
import { EmptyState, ErrorBanner, LoadingBlock, PageHeader, StatusBadge } from "../components/ui"
import { useAutoRefresh } from "../useAutoRefresh"

const STATUS_COLORS: Record<string, string> = {
  pending: "var(--chart-status-pending)",
  running: "var(--chart-status-running)",
  completed: "var(--chart-status-completed)",
  failed: "var(--chart-status-failed)",
  skipped: "var(--chart-status-skipped)",
  needs_review: "var(--chart-status-review)",
}

function StatCard({
  label,
  value,
  icon,
  tone,
}: {
  label: string
  value: number
  icon: ReactNode
  tone: string
}) {
  return (
    <div className="card flex items-center gap-4 p-5">
      <div className={cn("flex h-10 w-10 shrink-0 items-center justify-center rounded-lg", tone)}>
        {icon}
      </div>
      <div className="min-w-0">
        <p className="text-2xl font-bold tracking-tight text-slate-100">{formatNumber(value)}</p>
        <p className="truncate text-xs font-medium tracking-wider text-gray-400 uppercase">
          {label}
        </p>
      </div>
    </div>
  )
}

function ThreatSeverityCard({ threats }: { threats: ThreatAnalyticsResponse | null }) {
  const count = (level: number) =>
    threats?.by_severity.find((s) => s.severity === level)?.count ?? 0
  const flagged = (count(4) ?? 0) + (count(5) ?? 0)
  const total = threats?.total ?? 0
  const share = total > 0 ? ((flagged / total) * 100).toFixed(1) : "0.0"
  const critical = flagged > 0 && count(4) === 0
  // Percentage of the flagged total at each severity level — the "comparison"
  // the line chart below plots. Zero-total jobs yield an all-zero series.
  const distribution = [1, 2, 3, 4, 5].map((level) => ({
    level,
    value: total > 0 ? (count(level) / total) * 100 : 0,
  }))

  return (
    <div className="card flex flex-col p-5">
      <div className="flex items-start justify-between gap-2">
        <div className="flex items-center gap-3">
          <div className="flex h-9 w-9 items-center justify-center rounded-lg bg-amber-500/15">
            <ShieldAlert className="h-5 w-5 text-amber-500" />
          </div>
          <div>
            <p className="text-sm font-semibold text-slate-200">Threat severity</p>
            <p className="text-[11px] tracking-wider text-slate-500 uppercase">
              High &amp; critical threats
            </p>
          </div>
        </div>
        <span
          className={cn(
            "rounded-full border px-2.5 py-0.5 text-[11px] font-semibold tracking-wider",
            critical
              ? "border-rose-500/40 bg-rose-500/10 text-rose-500"
              : "border-amber-500/40 bg-amber-500/10 text-amber-500",
          )}
        >
          {critical ? "CRITICAL" : "HIGH"}
        </span>
      </div>

      <div className="mt-5 flex items-baseline gap-3">
        <span className="text-4xl font-bold tracking-tight text-amber-500">
          {formatNumber(flagged)}
        </span>
        <span className="text-xs tracking-wider text-slate-500 uppercase">threats flagged</span>
      </div>

      <div className="mt-4">
        <p className="mb-1 text-[11px] tracking-wider text-slate-500 uppercase">
          Share by severity
        </p>
        <SeverityTrendChart data={distribution} unit="%" />
      </div>

      <div className="mt-3 flex items-center justify-between">
        <p className="text-[11px] text-slate-500">{share}% of flagged threats</p>
        <Link
          to="/analytics"
          className="inline-flex items-center gap-0.5 text-xs font-medium text-amber-500 transition hover:text-amber-400"
        >
          Details
          <ChevronRight className="h-3.5 w-3.5" />
        </Link>
      </div>
    </div>
  )
}

function StatusDonut({ data }: { data: { name: string; value: number }[] }) {
  const total = data.reduce((sum, d) => sum + d.value, 0)
  if (!total) {
    return (
      <div className="flex min-h-48 flex-1 items-center justify-center text-sm text-slate-600">
        No jobs yet
      </div>
    )
  }
  return (
    <div className="flex min-h-48 flex-1 items-center justify-center gap-4 sm:gap-6">
      <div className="relative h-48 w-48 shrink-0">
        <PieChart width={192} height={192}>
          <Pie
            data={data}
            dataKey="value"
            nameKey="name"
            cx="50%"
            cy="50%"
            innerRadius={55}
            outerRadius={80}
            paddingAngle={3}
            strokeWidth={0}
          >
            {data.map((d) => (
              <Cell key={d.name} fill={STATUS_COLORS[d.name] ?? "var(--chart-axis)"} />
            ))}
          </Pie>
          <Tooltip
            contentStyle={{
              background: "var(--chart-tooltip-bg)",
              border: "1px solid var(--chart-tooltip-border)",
              borderRadius: 8,
              fontSize: 12,
              color: "var(--chart-tooltip-label)",
            }}
            itemStyle={{ color: "var(--chart-tooltip-text)" }}
          />
        </PieChart>
        <div className="pointer-events-none absolute inset-0 flex flex-col items-center justify-center">
          <span className="text-2xl font-bold text-slate-100">{formatNumber(total)}</span>
          <span className="text-[11px] tracking-wider text-slate-500 uppercase">jobs</span>
        </div>
      </div>
      <div className="flex min-w-0 flex-col justify-center gap-1.5">
        {data.map((d) => (
          <span key={d.name} className="inline-flex items-center gap-1.5 text-xs text-slate-400">
            <span
              className="h-2 w-2 shrink-0 rounded-full"
              style={{ background: STATUS_COLORS[d.name] ?? "var(--chart-axis)" }}
            />
            {d.name.replace("_", " ")} ({d.value})
          </span>
        ))}
      </div>
    </div>
  )
}

export default function Dashboard() {
  const { session } = useAuth()
  const isAdmin = session?.user.role === "admin"
  const [data, setData] = useState<UserJobsResponse | null>(null)
  const [threats, setThreats] = useState<ThreatAnalyticsResponse | null>(null)
  const [loading, setLoading] = useState(true)
  const [error, setError] = useState<string | null>(null)

  const load = useCallback(async () => {
    try {
      if (!session) {
        setData(null)
        setError(null)
        return
      }
      const res = isAdmin ? await api.getAllJobs() : await api.getUserJobs(session.user.user_id)
      setData(res)
      setError(null)
    } catch (e) {
      setError(e instanceof Error ? e.message : "Could not load your jobs.")
    } finally {
      setLoading(false)
    }
  }, [session, isAdmin])

  const loadThreats = useCallback(async () => {
    try {
      setThreats(await api.getThreatAnalytics())
    } catch {
      // Keep the last successful snapshot during a transient refresh failure.
    }
  }, [])

  useEffect(() => {
    setLoading(true)
    void load()
    void loadThreats()
  }, [load, loadThreats])

  // Counts and the threat summary move on their own; poll both so the page
  // needs no manual refresh.
  useAutoRefresh({ load })
  useAutoRefresh({ load: loadThreats })

  const jobs = useMemo(() => data?.jobs ?? [], [data])
  const sorted = useMemo(
    () =>
      [...jobs].sort((a, b) =>
        Number(b.status === "running") - Number(a.status === "running") ||
        (b.created_at ?? "").localeCompare(a.created_at ?? ""),
      ),
    [jobs],
  )
  const counts = useMemo(() => {
    const map: Record<string, number> = {}
    for (const j of jobs) map[j.status] = (map[j.status] ?? 0) + 1
    return map
  }, [jobs])
  const donutData = JOB_STATUSES.filter((s) => counts[s]).map((s) => ({
    name: s,
    value: counts[s],
  }))
  const activeCount = (counts.pending ?? 0) + (counts.running ?? 0)

  return (
    <div>
      <PageHeader
        title="Dashboard"
        actions={
          <Link to="/new-crawl" className="btn-primary">
            <Rocket className="h-4 w-4" />
            New crawl
          </Link>
        }
      />

      {error && (
        <div className="mb-6">
          <ErrorBanner message={error} onRetry={() => void load()} />
        </div>
      )}

      {loading && !data ? (
        <LoadingBlock label="Loading your jobs..." />
      ) : (
        <div className="space-y-5">
          <div className="grid grid-cols-1 gap-4 sm:grid-cols-2 xl:grid-cols-4">
            <StatCard
              label="Total jobs"
              value={jobs.length}
              icon={<Waypoints className="h-5 w-5 text-sky-600" />}
              tone="bg-sky-500/15"
            />
            <StatCard
              label="Active jobs"
              value={activeCount}
              icon={<Clock3 className="h-5 w-5 text-amber-500" />}
              tone="bg-amber-500/15"
            />
            <StatCard
              label="Completed"
              value={counts.completed ?? 0}
              icon={<CheckCircle2 className="h-5 w-5 text-emerald-600" />}
              tone="bg-emerald-500/15"
            />
            <StatCard
              label="Failed"
              value={counts.failed ?? 0}
              icon={<CircleX className="h-5 w-5 text-rose-500" />}
              tone="bg-rose-500/15"
            />
          </div>

          <div className="grid grid-cols-1 items-stretch gap-5 lg:grid-cols-2">
            <div className="card flex h-full flex-col p-5">
              <div className="mb-2 flex items-center justify-between">
                <h2 className="text-sm font-semibold text-slate-200">Jobs by status</h2>
                <Link to="/jobs" className="text-xs text-indigo-400 hover:text-indigo-300">
                  View all
                </Link>
              </div>
              <StatusDonut data={donutData} />
            </div>

            <ThreatSeverityCard threats={threats} />
          </div>

          <div className="card overflow-hidden">
            <div className="flex items-center justify-between px-5 py-4">
              <h2 className="text-sm font-semibold text-slate-200">Recent jobs</h2>
            </div>
            {sorted.length === 0 ? (
              <EmptyState
                title="No jobs yet"
                hint="Start a crawl to see jobs here."
                icon={<Search className="h-8 w-8" />}
              />
            ) : (
              <ul className="divide-y divide-slate-800/70 border-t border-slate-800/70">
                {sorted.slice(0, 5).map((job) => (
                  <li key={job.job_id}>
                    <Link
                      to={`/jobs/${encodeURIComponent(job.job_id)}`}
                      className="flex items-center gap-4 px-5 py-3 transition hover:bg-slate-800/40"
                    >
                      <span className="font-mono text-xs text-sky-600">{job.job_id}</span>
                      <span className="min-w-0 flex-1 truncate text-sm text-slate-300">
                        {job.url}
                      </span>
                      <span className="hidden text-xs text-slate-500 sm:block">
                        {relativeTime(job.created_at)}
                      </span>
                      <StatusBadge status={job.status} />
                    </Link>
                  </li>
                ))}
              </ul>
            )}
          </div>
        </div>
      )}
    </div>
  )
}
