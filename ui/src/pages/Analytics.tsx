import { useCallback, useEffect, useState } from "react"
import type { FormEvent } from "react"
import { useNavigate } from "react-router-dom"
import { SeverityTrendChart } from "../components/SeverityTrendChart"
import { useAutoRefresh } from "../useAutoRefresh"
import {
  BarChart3,
  CheckCircle2,
  ChevronLeft,
  ChevronRight,
  ClipboardCheck,
  Loader2,
  Lock,
  Network,
  ShieldAlert,
} from "lucide-react"
import { api, ApiError } from "../api"
import { useAuth } from "../config"
import {
  CONTENT_TOPICS,
  INTELLIGENCE_CATEGORIES,
  SOURCE_TYPES,
} from "../types"
import type {
  EntityMentionsResponse,
  EntitySummaryResponse,
  EvaluationResponse,
  MetricsResponse,
  ThreatAnalyticsResponse,
  ThreatRecentRow,
} from "../types"
import { cn, formatNumber } from "../utils"
import {
  CopyButton,
  ErrorBanner,
  LoadingBlock,
  Msg,
  PageHeader,
} from "../components/ui"
import { HeaderFilter } from "../components/HeaderFilter"

const DIMENSIONS = [
  { key: "source_type", title: "Source type", tone: "bg-sky-500" },
  { key: "topic", title: "Topic", tone: "bg-emerald-500" },
  { key: "category", title: "Category", tone: "bg-violet-500" },
] as const

const SEVERITY_STYLES: Record<number, string> = {
  1: "border border-emerald-500/40 bg-emerald-500/10 text-emerald-600",
  2: "border border-lime-500/40 bg-lime-500/10 text-lime-500",
  3: "border border-amber-500/40 bg-amber-500/10 text-amber-500",
  4: "border border-orange-500/40 bg-orange-500/10 text-orange-500",
  5: "border border-rose-500/40 bg-rose-500/10 text-rose-500",
}

function MetricBar({ value, tone }: { value: number | null; tone: string }) {
  const width = value === null ? 0 : Math.min(100, Math.max(0, value * 100))
  return (
    <div className="h-1.5 w-full overflow-hidden rounded-full bg-slate-800">
      <div
        className={cn("h-full rounded-full transition-all duration-500", tone)}
        style={{ width: `${width}%` }}
      />
    </div>
  )
}

/** One accuracy reading for a dimension. The sample count sits beside the
 *  percentage on purpose: a perfect score from three labels and one from three
 *  thousand look identical otherwise, and the smaller number is the one that
 *  gets over-trusted. */
function MetricCard({
  title,
  samples,
  accuracy,
  macroF1,
  tone,
}: {
  title: string
  samples: number
  accuracy: number | null
  macroF1: number | null
  tone: string
}) {
  return (
    <div className="card flex min-w-0 flex-col p-5">
      <div className="flex items-start justify-between gap-3">
        <h3 className="text-sm font-semibold text-slate-200">{title}</h3>
        <span className="shrink-0 rounded-full border border-slate-700 bg-slate-900 px-2 py-0.5 text-[11px] tabular-nums text-slate-400">
          {formatNumber(samples)} sample{samples === 1 ? "" : "s"}
        </span>
      </div>

      <div className="mt-4 flex items-end justify-between gap-3">
        <div className="min-w-0">
          <div className="text-4xl leading-none font-bold tracking-tight text-slate-50">
            {accuracy === null ? "--" : `${(accuracy * 100).toFixed(1)}%`}
          </div>
          <div className="mt-1.5 text-[11px] tracking-[0.15em] text-slate-500 uppercase">
            Accuracy
          </div>
        </div>
        <div className="shrink-0 text-right">
          <div className="text-lg font-semibold tabular-nums text-slate-200">
            {macroF1 === null ? "--" : macroF1.toFixed(4)}
          </div>
          <div className="mt-1 text-[11px] tracking-[0.15em] text-slate-500 uppercase">
            Macro F1
          </div>
        </div>
      </div>

      <div className="mt-4">
        <MetricBar value={accuracy} tone={tone} />
      </div>
    </div>
  )
}

/** Identity of the item being labelled. These are shown, not edited: a label
 *  is meaningless if the form can be pointed at a different item than the one
 *  the reviewer was actually looking at. */
function LockedField({ label, value }: { label: string; value: string }) {
  return (
    <div className="min-w-0">
      <span className="label flex items-center gap-1.5">
        <Lock className="h-3 w-3" aria-hidden />
        {label}
      </span>
      <div className="rounded-lg border border-slate-800 bg-black/60 px-3 py-2 font-mono text-xs break-all text-slate-200">
        {value}
      </div>
    </div>
  )
}

/** Stable identity for a flagged row, shared by the React key and by the
 *  "which single summary is open" state so the two can never drift apart. */
function rowKey(row: ThreatRecentRow): string {
  return `${row.job_id}-${row.item_id}`
}

function SeverityBadge({ severity }: { severity: number }) {
  return (
    <span
      className={cn(
        "inline-flex items-center gap-1 rounded-full px-2.5 py-0.5 text-xs font-medium whitespace-nowrap",
        SEVERITY_STYLES[severity] ?? "border border-slate-600 bg-slate-800/60 text-slate-300",
      )}
    >
      S{severity}
    </span>
  )
}

type AnalyticsSection = "threats" | "entities" | "evaluation"

/** Section switcher, top right of the page header. */
const ANALYTICS_SECTIONS: { key: AnalyticsSection; label: string }[] = [
  { key: "threats", label: "Threats" },
  { key: "entities", label: "Entities" },
  { key: "evaluation", label: "Evaluation" },
]

/** Rows per page in the flagged-content list. 100 is the floor for partial
 *  lists across the console: a window so small that the first hundred items
 *  take five pages to reach is not useful for triage. */
const THREAT_PAGE_SIZE = 100

export default function Analytics() {
  const { session } = useAuth()
  const navigate = useNavigate()

  const [metrics, setMetrics] = useState<MetricsResponse | null>(null)
  const [metricsLoading, setMetricsLoading] = useState(true)
  const [metricsError, setMetricsError] = useState<string | null>(null)

  const [threats, setThreats] = useState<ThreatAnalyticsResponse | null>(null)
  const [threatsLoading, setThreatsLoading] = useState(true)
  const [threatsError, setThreatsError] = useState<string | null>(null)

  // Render one analysis workspace at a time.
  const [section, setSection] = useState<AnalyticsSection>("threats")
  // Server-side paging for the flagged-content list.
  const [threatPage, setThreatPage] = useState(0)

  const [entities, setEntities] = useState<EntitySummaryResponse | null>(null)
  const [entitiesLoading, setEntitiesLoading] = useState(true)
  const [entitiesError, setEntitiesError] = useState<string | null>(null)
  const [mentions, setMentions] = useState<EntityMentionsResponse | null>(null)
  const [mentionsLoading, setMentionsLoading] = useState(false)


  // The row picked from the Threats table. The form only exists once one is
  // chosen, so Item ID / Job ID / evaluator read as fixed values below.
  const [evalTarget, setEvalTarget] = useState<ThreatRecentRow | null>(null)
  // At most one summary is open at a time: several of these run to a full
  // paragraph, and letting them all expand pushes every other column off the
  // screen and turns the list into a wall of scrolling text.
  const [expandedSummary, setExpandedSummary] = useState<string | null>(null)
  const [sourceType, setSourceType] = useState("")
  const [topic, setTopic] = useState("")
  const [category, setCategory] = useState("")
  const [threatCategoryFilter, setThreatCategoryFilter] = useState("")
  const [threatSeverityFilter, setThreatSeverityFilter] = useState("")
  const [threatSourceFilter, setThreatSourceFilter] = useState("")
  const [submitting, setSubmitting] = useState(false)
  const [formError, setFormError] = useState<string | null>(null)
  const [success, setSuccess] = useState<EvaluationResponse | null>(null)

  const loadMetrics = useCallback(async () => {
    try {
      setMetrics(await api.getMetrics())
      setMetricsError(null)
    } catch (e) {
      if (e instanceof ApiError && e.status === 503) {
        setMetricsError("Analytics database unavailable - is ClickHouse running?")
      } else {
        setMetricsError(e instanceof Error ? e.message : "Failed to load metrics")
      }
    } finally {
      setMetricsLoading(false)
    }
  }, [])

  const loadThreats = useCallback(async () => {
    try {
      setThreats(
        await api.getThreatAnalytics({
          offset: threatPage * THREAT_PAGE_SIZE,
          limit: THREAT_PAGE_SIZE,
          category: threatCategoryFilter || undefined,
          severity: threatSeverityFilter ? Number(threatSeverityFilter) : undefined,
          source_type: threatSourceFilter || undefined,
        }),
      )
      setThreatsError(null)
    } catch (e) {
      setThreatsError(
        e instanceof ApiError && e.status === 503
          ? "Analytics database unavailable - is ClickHouse running?"
          : e instanceof Error
            ? e.message
            : "Failed to load threat analytics",
      )
    } finally {
      setThreatsLoading(false)
    }
  }, [threatPage, threatCategoryFilter, threatSeverityFilter, threatSourceFilter])

  const loadEntities = useCallback(async () => {
    try {
      setEntities(await api.getIntelligenceEntities(100))
      setEntitiesError(null)
    } catch (e) {
      setEntitiesError(
        e instanceof ApiError && e.status === 503
          ? "Analytics database unavailable - is ClickHouse running?"
          : e instanceof Error
            ? e.message
            : "Failed to load entity intelligence",
      )
    } finally {
      setEntitiesLoading(false)
    }
  }, [])

  const loadMentions = useCallback(async (entity: string) => {
    setMentionsLoading(true)
    try {
      setMentions(await api.searchEntityMentions(entity, 100))
    } catch (e) {
      setMentions({ entity, total: 0, mentions: [] })
    } finally {
      setMentionsLoading(false)
    }
  }, [])


  useEffect(() => {
    if (section === "evaluation") void loadMetrics()
    if (section === "threats") void loadThreats()
    if (section === "entities") void loadEntities()
  }, [loadMetrics, loadThreats, loadEntities, section])

  // Refresh the visible section every 5s; no manual refresh button anywhere.
  useAutoRefresh({ load: loadThreats, enabled: section === "threats" })
  useAutoRefresh({ load: loadEntities, enabled: section === "entities" })
  useAutoRefresh({ load: loadMetrics, enabled: section === "evaluation" })

  useEffect(() => {
    setThreatPage(0)
  }, [threatCategoryFilter, threatSeverityFilter, threatSourceFilter])

  const categoryOptions = (threats?.categories ?? []).map((value) => ({
    value,
    label: value.replace(/_/g, " "),
    count: threats?.by_category.find((entry) => entry.category === value)?.count ?? 0,
  }))

  const sourceOptions = (threats?.sources ?? []).map((value) => ({
    value,
    label: value.replace(/_/g, " "),
  }))

  const severityOptions = [1, 2, 3, 4, 5].map((level) => ({
    value: String(level),
    label: `Severity ${level}`,
    count: threats?.by_severity.find((entry) => entry.severity === level)?.count ?? 0,
  }))

  const submitEvaluation = async (e: FormEvent) => {
    e.preventDefault()
    setFormError(null)
    setSuccess(null)

    if (!evalTarget) {
      setFormError("Pick an item from the Flagged content table first.")
      return
    }
    if (!sourceType || !topic || !category) {
      setFormError("Choose the source type, topic and category.")
      return
    }

    setSubmitting(true)
    try {
      const res = await api.submitEvaluation({
        item_id: evalTarget.item_id,
        job_id: evalTarget.job_id,
        evaluated_by: session?.user.username ?? "",
        expected_source_type: sourceType,
        expected_topic: topic,
        expected_category: category,
      })
      setSuccess(res)
      void loadMetrics()
    } catch (err) {
      if (err instanceof ApiError && err.status === 404) {
        setFormError(
          "No model analysis found for this item/job pair. The llm-worker must analyze it first.",
        )
      } else if (err instanceof ApiError && err.status === 503) {
        setFormError("Reports are unavailable right now. Try again soon.")
      } else {
        setFormError(err instanceof Error ? err.message : "Could not save this.")
      }
    } finally {
      setSubmitting(false)
    }
  }

  // Pick a flagged row and open the Evaluation workspace already scoped to it.
  // Switching section is what makes this a real redirect — the form lives only
  // in the Evaluation section, so the old scroll-only version appeared to do
  // nothing when clicked from the Threats table.
  const startEvaluation = (row: ThreatRecentRow) => {
    setEvalTarget(row)
    setSourceType(row.source_type)
    setTopic("other")
    setCategory(row.category)
    setFormError(null)
    setSuccess(null)
    setSection("evaluation")
  }

  // Scroll once the Evaluation section has actually rendered.
  useEffect(() => {
    if (section !== "evaluation" || !evalTarget) return
    const raf = requestAnimationFrame(() =>
      document
        .getElementById("human-evaluation")
        ?.scrollIntoView({ behavior: "smooth", block: "start" }),
    )
    return () => cancelAnimationFrame(raf)
  }, [section, evalTarget])

  const threatTotal = threats?.total ?? 0
  const highCriticalTotal = threats?.by_severity
    .filter((item) => item.severity >= 4)
    .reduce((sum, item) => sum + item.count, 0) ?? 0
  const criticalTotal = threats?.by_severity
    .filter((item) => item.severity === 5)
    .reduce((sum, item) => sum + item.count, 0) ?? 0
  const threatFrom = threatTotal === 0 ? 0 : threatPage * THREAT_PAGE_SIZE + 1
  const threatTo = threatPage * THREAT_PAGE_SIZE + (threats?.recent.length ?? 0)

  return (
    <div>
      <PageHeader
        title="Analytics"
        actions={
          <div
            className="flex rounded-lg border border-slate-800 bg-slate-900/60 p-1"
            role="tablist"
            aria-label="Analytics section"
          >
            {ANALYTICS_SECTIONS.map((s) => (
              <button
                key={s.key}
                type="button"
                role="tab"
                aria-selected={section === s.key}
                onClick={() => setSection(s.key)}
                className={cn(
                  "cursor-pointer rounded-md px-3 py-1.5 text-xs font-medium transition",
                  section === s.key
                    ? "bg-sky-500/20 text-sky-400"
                    : "text-slate-400 hover:text-slate-200",
                )}
              >
                {s.label}
              </button>
            ))}
          </div>
        }
      />

      {section === "evaluation" && metricsError && (
        <div className="mb-6">
          <ErrorBanner message={metricsError} onRetry={() => void loadMetrics()} />
        </div>
      )}

      {section === "evaluation" && (metricsLoading && !metrics ? (
        <LoadingBlock label="Loading evaluation metrics..." />
      ) : metrics ? (
        <>
          <div className="mb-4 grid grid-cols-1 gap-4 sm:grid-cols-2 xl:grid-cols-3">
            {DIMENSIONS.map((dim) => {
              const m = metrics[dim.key]
              return (
                <MetricCard
                  key={dim.key}
                  title={dim.title}
                  samples={m.samples}
                  accuracy={m.accuracy}
                  macroF1={m.macro_f1}
                  tone={dim.tone}
                />
              )
            })}
          </div>
          <p className="mb-2 text-xs text-slate-600">
            Based on{" "}
            <span className="font-medium text-slate-400">
              {metrics.coverage?.labeled_items ?? 0}
            </span>{" "}
            human-labelled item
            {(metrics.coverage?.labeled_items ?? 0) === 1 ? "" : "s"} out of{" "}
            {(metrics.coverage?.total_analyzed_items ?? 0).toLocaleString()} analysed
            {metrics.coverage?.labeled_items ? (
              <>
                {" "}
                ({" "}
                {(
                  ((metrics.coverage.labeled_items /
                    Math.max(metrics.coverage.total_analyzed_items, 1)) *
                  100
                ).toFixed(1)
                )}
                % sampled )
              </>
            ) : (
              " — label some items above to get a first reading."
            )}
          </p>
        </>
      ) : null)}

      {/* ---------------- Threat intelligence ---------------- */}
      {section === "threats" && (
      <section className="mb-10">
        <h2 className="mb-1 flex items-center gap-2 text-base font-semibold text-slate-100">
          <ShieldAlert className="h-5 w-5 text-rose-400" />
          Threat overview
        </h2>

        {threatsError && (
          <div className="mb-4">
            <ErrorBanner message={threatsError} onRetry={() => void loadThreats()} />
          </div>
        )}

        {threatsLoading && !threats ? (
          <LoadingBlock label="Loading threat analytics..." />
        ) : threats ? (
            <>
              <div className="mb-6 grid grid-cols-1 gap-4 sm:grid-cols-3">
                <div className="card p-5">
                  <p className="text-[11px] tracking-wider text-slate-500 uppercase">
                    Total classified items
                  </p>
                  <p className="mt-2 text-3xl font-bold tracking-tight text-slate-50">
                    {formatNumber(threatTotal)}
                  </p>
                  <p className="mt-2 text-xs text-slate-500">Across all current classifications</p>
                </div>
                <div className="card p-5">
                  <p className="text-[11px] tracking-wider text-slate-500 uppercase">
                    High risk
                  </p>
                  <p className="mt-2 text-3xl font-bold tracking-tight text-orange-400">
                    {formatNumber(highCriticalTotal)}
                  </p>
                  <p className="mt-2 text-xs text-slate-500">Severity 4 findings</p>
                </div>
                <div className="card p-5">
                  <p className="text-[11px] tracking-wider text-slate-500 uppercase">
                    Critical
                  </p>
                  <p className="mt-2 text-3xl font-bold tracking-tight text-rose-400">
                    {formatNumber(criticalTotal)}
                  </p>
                  <p className="mt-2 text-xs text-slate-500">Severity 5 findings</p>
                </div>
              </div>

              <div className="mb-6 grid grid-cols-1 gap-6 xl:grid-cols-2">
                <div className="card p-5">
                  <div className="mb-3 flex items-center justify-between gap-3">
                    <div>
                      <h3 className="text-sm font-semibold text-slate-200">Severity distribution</h3>
                      <p className="mt-1 text-xs text-slate-500">Classified items by risk level</p>
                    </div>
                    <span className="rounded-full border border-slate-700 px-2 py-0.5 text-[11px] text-slate-400">
                      Live
                    </span>
                  </div>
                  <SeverityTrendChart
                    data={[1, 2, 3, 4, 5].map((level) => ({
                      level,
                      value: threats.by_severity.find((s) => s.severity === level)?.count ?? 0,
                    }))}
                  />
                </div>

                <div className="card table-scroll p-0">
                  <div className="border-b border-slate-800 px-4 py-3">
                    <h3 className="text-sm font-semibold text-slate-200">Category distribution</h3>
                    <p className="mt-1 text-xs text-slate-500">Classified items by intelligence category</p>
                  </div>
                  <table className="w-full min-w-[420px] text-left text-sm">
                    <thead>
                      <tr className="border-b border-slate-800 text-[11px] tracking-wider text-slate-500 uppercase">
                        <th className="px-4 py-3 font-medium">Category</th>
                        <th className="px-4 py-3 font-medium">Items</th>
                      </tr>
                    </thead>
                    <tbody>
                      {threats.by_category.map((c) => (
                        <tr key={c.category} className="border-b border-slate-800/60 last:border-0">
                          <td data-label="Category" className="px-4 py-2.5 capitalize text-slate-200">
                            {c.category.replace(/_/g, " ")}
                          </td>
                          <td data-label="Items" className="px-4 py-2.5 tabular-nums text-slate-300">
                            {formatNumber(c.count)}
                          </td>
                        </tr>
                      ))}
                    </tbody>
                  </table>
                </div>
              </div>

              <div className="card mt-6 overflow-hidden p-0">
                <div className="flex flex-wrap items-center justify-between gap-3 border-b border-slate-800 px-4 py-3">
                  <span className="text-sm font-semibold text-slate-200">Flagged content</span>
                  <span className="text-[11px] text-slate-500">
                    Click a row to view its parsed content, or press Evaluate to score it
                  </span>
                </div>

                <div className="flex flex-wrap items-center justify-end gap-2 border-b border-slate-800/60 px-4 py-2.5">
                  <span className="text-[11px] tabular-nums text-slate-500">
                    {threatTotal === 0
                      ? "No matching items"
                      : `Showing ${formatNumber(threatFrom)}-${formatNumber(threatTo)} of ${formatNumber(threatTotal)}`}
                  </span>
                  <button
                    type="button"
                    onClick={() => setThreatPage((p) => Math.max(0, p - 1))}
                    disabled={threatPage === 0}
                    className="btn-secondary px-2 py-1 text-xs disabled:cursor-not-allowed disabled:opacity-40"
                    title="Previous page"
                  >
                    <ChevronLeft className="h-3.5 w-3.5" />
                    Prev
                  </button>
                  <button
                    type="button"
                    onClick={() => setThreatPage((p) => p + 1)}
                    disabled={!threats?.has_more}
                    className="btn-secondary px-2 py-1 text-xs disabled:cursor-not-allowed disabled:opacity-40"
                    title="Next page"
                  >
                    Next
                    <ChevronRight className="h-3.5 w-3.5" />
                  </button>
                </div>
                {/* Table header remains static while the rows scroll inside the card. */}
                <div className="table-scroll border-t border-slate-800/60">
                <table className="w-full min-w-[1040px] text-left text-sm">
                  <thead>
                    <tr className="border-b border-slate-800 text-[11px] tracking-wider text-slate-500 uppercase whitespace-nowrap">
                      <th className="px-4 py-3 font-medium">Item</th>
                      <th className="min-w-[120px] p-0 text-left">
                        <HeaderFilter
                          label="Category"
                          value={threatCategoryFilter}
                          options={categoryOptions}
                          activeCount={
                            threatCategoryFilter
                              ? threats?.by_category.find((entry) => entry.category === threatCategoryFilter)?.count ?? 0
                              : undefined
                          }
                          onChange={(value: string) => setThreatCategoryFilter(value)}
                        />
                      </th>
                      <th className="min-w-[112px] whitespace-nowrap p-0 text-left">
                        <HeaderFilter
                          label="Severity"
                          value={threatSeverityFilter}
                          options={severityOptions}
                          activeCount={
                            threatSeverityFilter
                              ? threats?.by_severity.find((entry) => entry.severity === Number(threatSeverityFilter))?.count ?? 0
                              : undefined
                          }
                          onChange={(value: string) => setThreatSeverityFilter(value)}
                        />
                      </th>
                      <th className="min-w-[104px] p-0 text-left">
                        <HeaderFilter
                          label="Source"
                          value={threatSourceFilter}
                          options={sourceOptions}
                          onChange={(value: string) => setThreatSourceFilter(value)}
                        />
                      </th>
                      <th className="min-w-[88px] whitespace-nowrap px-4 py-3 font-medium">Topic</th>
                      <th className="px-4 py-3 font-medium">URL</th>
                      <th className="px-4 py-3 font-medium">Summary</th>
                      <th className="px-4 py-3 font-medium" />
                    </tr>
                  </thead>
                  <tbody>
                    {threats.recent.length === 0 ? (
                      <tr>
                        <td colSpan={8} className="px-4 py-8 text-center text-sm text-slate-500">
                          No matching items for the current filters.
                        </td>
                      </tr>
                    ) : (
                      threats.recent.map((row) => (
                        <tr
                          key={rowKey(row)}
                          onClick={() => navigate(`/jobs/${row.job_id}/articles?itemId=${encodeURIComponent(row.item_id)}`)}
                          title="View parsed content in storage"
                          className="cursor-pointer border-b border-slate-800/60 last:border-0 hover:bg-slate-900/40"
                        >
                          <td data-label="Item" className="px-4 py-2.5">
                            <span className="font-mono text-xs text-sky-600">{row.item_id}</span>
                          </td>
                          <td data-label="Category" className="px-4 py-2.5 capitalize text-slate-200">
                            {row.category.replace(/_/g, " ")}
                          </td>
                          <td data-label="Severity" className="px-4 py-2.5">
                            <SeverityBadge severity={row.severity} />
                          </td>
                          <td data-label="Source" className="whitespace-nowrap px-4 py-2.5 capitalize text-slate-300">{row.source_type}</td>
                          <td data-label="Topic" className="min-w-[88px] whitespace-nowrap px-4 py-2.5 capitalize text-slate-300">
                            {row.topic ? row.topic.replace(/_/g, " ") : "—"}
                          </td>
                          <td data-label="URL" className="max-w-56 truncate px-4 py-2.5 font-mono text-xs text-slate-400" title={row.url}>
                            {row.url}
                          </td>
                          <td data-label="Summary" className="px-4 py-2.5 align-top text-xs text-slate-300">
                            <div className="min-w-0">
                              <p
                                className={cn(
                                  "max-w-[18rem] break-words",
                                  expandedSummary !== rowKey(row) && "line-clamp-2",
                                )}
                              >
                                {row.summary}
                              </p>
                              {row.summary.length > 120 && (
                                <button
                                  type="button"
                                  onClick={(e) => {
                                    e.stopPropagation()
                                    setExpandedSummary(
                                      expandedSummary === rowKey(row) ? null : rowKey(row),
                                    )
                                  }}
                                  className="mt-1 cursor-pointer text-[11px] font-medium text-sky-400 hover:text-sky-300"
                                >
                                  {expandedSummary === rowKey(row) ? "Show less" : "Show more"}
                                </button>
                              )}
                            </div>
                          </td>
                          <td className="px-4 py-2.5 text-right">
                            <button
                              type="button"
                              onClick={(e) => {
                                e.stopPropagation()
                                startEvaluation(row)
                              }}
                              className="inline-flex cursor-pointer items-center gap-1.5 rounded-md bg-indigo-600 px-3 py-1.5 text-xs font-semibold whitespace-nowrap text-white shadow-sm transition hover:bg-indigo-500 focus-visible:outline focus-visible:outline-2 focus-visible:outline-offset-2 focus-visible:outline-indigo-400"
                            >
                              <ClipboardCheck className="h-3.5 w-3.5" />
                              Evaluate
                            </button>
                          </td>
                        </tr>
                      ))
                    )}
                  </tbody>
                </table>
                </div>
              </div>
            </>
        ) : null}
      </section>
      )}

      {/* ---------------- Entity intelligence ---------------- */}
      {section === "entities" && (
      <section className="mb-10">
        <h2 className="mb-1 flex items-center gap-2 text-base font-semibold text-slate-100">
          <Network className="h-5 w-5 text-sky-400" />
          Entity intelligence
        </h2>

        {entitiesError && (
          <div className="mb-4">
            <ErrorBanner message={entitiesError} onRetry={() => void loadEntities()} />
          </div>
        )}

        {entitiesLoading && !entities ? (
          <LoadingBlock label="Loading entity intelligence..." />
        ) : entities && entities.total === 0 ? (
          <div className="card p-8 text-center text-sm text-slate-500">
            No entities yet.
          </div>
        ) : entities ? (
          <div className="card table-scroll p-0">
            <table className="w-full min-w-[720px] text-left text-sm">
              <thead>
                <tr className="border-b border-slate-800 text-[11px] tracking-wider text-slate-500 uppercase">
                  <th className="px-4 py-3 font-medium">Entity</th>
                  <th className="px-4 py-3 font-medium">Type</th>
                  <th className="px-4 py-3 font-medium">Pages</th>
                  <th className="px-4 py-3 font-medium">Sample sources</th>
                </tr>
              </thead>
              <tbody>
                {entities.entities.map((e) => (
                  <tr
                    key={`${e.entity_type}:${e.entity}`}
                    onClick={() => void loadMentions(e.entity)}
                    title={`Find every page mentioning "${e.entity}"`}
                    className="cursor-pointer border-b border-slate-800/60 last:border-0 hover:bg-slate-900/40"
                  >
                    <td data-label="Entity" className="px-4 py-2.5 font-mono text-xs break-all text-sky-300">{e.entity}</td>
                    <td data-label="Type" className="px-4 py-2.5">
                      <span className="rounded-full border border-slate-700 px-2 py-0.5 text-[11px] text-slate-400 capitalize">
                        {e.entity_type}
                      </span>
                    </td>
                    <td data-label="Pages" className="px-4 py-2.5 tabular-nums text-slate-300">{formatNumber(e.occurrences)}</td>
                    <td data-label="Sample sources" className="max-w-72 px-4 py-2.5 font-mono text-[11px] text-slate-500">
                      {e.sample_urls.length ? e.sample_urls[0] : "--"}
                    </td>
                  </tr>
                ))}
              </tbody>
            </table>
          </div>
        ) : null}

        {mentionsLoading && <LoadingBlock label={`Searching mentions of "${mentions?.entity ?? ""}"...`} />}

        {mentions && !mentionsLoading && (
          <div className="card mt-4 table-scroll p-0">
            <div className="flex items-center justify-between gap-2 border-b border-slate-800 px-4 py-3">
              <span className="text-sm font-semibold text-slate-200">
                Pages mentioning <span className="font-mono text-sky-300">{mentions.entity}</span>
              </span>
              <span className="text-[11px] text-slate-500">{formatNumber(mentions.total)} found</span>
            </div>
            {mentions.total === 0 ? (
              <p className="px-4 py-6 text-center text-sm text-slate-500">No mentions found.</p>
            ) : (
              <table className="w-full min-w-[720px] text-left text-sm">
                <thead>
                  <tr className="border-b border-slate-800 text-[11px] tracking-wider text-slate-500 uppercase">
                    <th className="px-4 py-3 font-medium">Item</th>
                    <th className="px-4 py-3 font-medium">Category</th>
                    <th className="px-4 py-3 font-medium">Severity</th>
                    <th className="px-4 py-3 font-medium">URL</th>
                  </tr>
                </thead>
                <tbody>
                  {mentions.mentions.map((m, i) => (
                    <tr
                      key={`${m.item_id}-${i}`}
                      onClick={() => navigate(`/jobs/${m.job_id}/articles?itemId=${encodeURIComponent(m.item_id)}`)}
                      className="cursor-pointer border-b border-slate-800/60 last:border-0 hover:bg-slate-900/40"
                    >
                      <td data-label="Item" className="px-4 py-2.5 font-mono text-xs text-sky-600">{m.item_id}</td>
                      <td data-label="Category" className="px-4 py-2.5 capitalize text-slate-200">{m.category.replace(/_/g, " ")}</td>
                      <td data-label="Severity" className="px-4 py-2.5">
                        <SeverityBadge severity={m.severity} />
                      </td>
                      <td data-label="URL" className="max-w-72 truncate px-4 py-2.5 font-mono text-xs text-slate-400" title={m.url}>
                        {m.url}
                      </td>
                    </tr>
                  ))}
                </tbody>
              </table>
            )}
          </div>
        )}
      </section>
      )}

      {/* ---------------- Human evaluation ---------------- */}
      {section === "evaluation" && success ? (
        <div id="human-evaluation" className="card p-6">
          <Msg tone="success" className="items-center text-sm sm:justify-between">
            <CheckCircle2 className="h-4 w-4 shrink-0" aria-hidden />
            <span className="min-w-0 flex-1">
              Submitted — the label was recorded against{" "}
              <span className="font-mono">{success.item_id}</span>.
            </span>
            <CopyButton value={success.evaluation_id} label="Copy ID" />
          </Msg>
          <p className="mt-4 text-xs text-slate-500">
            Open the Threats section and press Evaluate on another flagged row to score the next
            item.
          </p>
        </div>
      ) : section === "evaluation" && !evalTarget ? (
        <div
          id="human-evaluation"
          className="card flex flex-col items-center gap-3 p-10 text-center"
        >
          <ClipboardCheck className="h-8 w-8 text-slate-600" aria-hidden />
          <h2 className="text-base font-semibold text-slate-200">No item selected</h2>
          <p className="max-w-md text-sm text-slate-500">
            Evaluations start from the flagged content list. Open Threats and press Evaluate on a
            row to label it.
          </p>
          <button type="button" className="btn-secondary mt-1" onClick={() => setSection("threats")}>
            Go to Threats
          </button>
        </div>
      ) : section === "evaluation" && evalTarget ? (
        <div id="human-evaluation" className="card max-w-3xl p-6">
          <h2 className="mb-1 flex items-center gap-2 text-base font-semibold text-slate-100">
            <ClipboardCheck className="h-5 w-5 text-sky-400" />
            Submit a human evaluation
          </h2>
          <p className="mb-5 text-xs text-slate-500">
            Score the model's labels for this item. Item, job and evaluator are fixed to what you
            selected.
          </p>

          <form onSubmit={(e) => void submitEvaluation(e)} className="space-y-5">
            <div className="grid grid-cols-1 gap-4 sm:grid-cols-3">
              <LockedField label="Item ID" value={evalTarget.item_id} />
              <LockedField label="Job ID" value={evalTarget.job_id} />
              <LockedField label="Evaluated by" value={session?.user.username ?? ""} />
            </div>

            <div className="grid grid-cols-1 gap-4 sm:grid-cols-3">
            <div>
              <label className="label" htmlFor="ev-source">
                Expected source type *
              </label>
              <select
                id="ev-source"
                className="input capitalize"
                value={sourceType}
                onChange={(e) => setSourceType(e.target.value)}
              >
                <option value="">Select...</option>
                {SOURCE_TYPES.map((s) => (
                  <option key={s} value={s}>
                    {s}
                  </option>
                ))}
              </select>
            </div>
            <div>
              <label className="label" htmlFor="ev-topic">
                Expected topic *
              </label>
              <select
                id="ev-topic"
                className="input"
                value={topic}
                onChange={(e) => setTopic(e.target.value)}
              >
                <option value="">Select...</option>
                {CONTENT_TOPICS.map((t) => (
                  <option key={t} value={t}>
                    {t}
                  </option>
                ))}
              </select>
            </div>
            <div>
              <label className="label" htmlFor="ev-cat">
                Expected category *
              </label>
              <select
                id="ev-cat"
                className="input"
                value={category}
                onChange={(e) => setCategory(e.target.value)}
              >
                <option value="">Select...</option>
                {INTELLIGENCE_CATEGORIES.map((c) => (
                  <option key={c} value={c}>
                    {c.replace("_", " ")}
                  </option>
                ))}
              </select>
            </div>
          </div>

          {formError && <Msg tone="error" className="text-sm">{formError}</Msg>}

          <div className="flex flex-wrap items-center gap-3">
            <button type="submit" className="btn-primary min-w-48" disabled={submitting}>
              {submitting ? (
                <Loader2 className="h-4 w-4 animate-spin" />
              ) : (
                <BarChart3 className="h-4 w-4" />
              )}
              {submitting ? "Recording..." : "Record evaluation"}
            </button>
            <button
              type="button"
              className="btn-secondary"
              onClick={() => {
                setEvalTarget(null)
                setFormError(null)
              }}
            >
              Cancel
            </button>
          </div>
        </form>
      </div>
      ) : null}
    </div>
  )
}
