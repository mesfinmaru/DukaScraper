import { useEffect, useRef, useState } from "react"
import type { FormEvent } from "react"
import { Link } from "react-router-dom"
import { Braces, ExternalLink, FileSearch, Loader2, Search as SearchIcon, Sparkles } from "lucide-react"
import { api, ApiError } from "../api"
import type { SearchDoc, SemanticSearchResponse } from "../types"
import { cn, formatDateTime, formatNumber, highlightText, languageLabel } from "../utils"
import { EmptyState, ErrorBanner, LoadingBlock, PageHeader } from "../components/ui"

function str(doc: SearchDoc, ...keys: string[]): string | null {
  for (const key of keys) {
    const v = doc[key]
    if (typeof v === "string" && v.trim()) return v
  }
  return null
}

function num(doc: SearchDoc, key: string): number | null {
  const v = doc[key]
  return typeof v === "number" ? v : null
}

/** Picks a short excerpt of long text around the first token match. */
function excerpt(text: string, tokens: string[]): { text: string; truncated: boolean } {
  const lower = text.toLowerCase()
  let idx = -1
  for (const t of tokens) {
    const found = lower.indexOf(t.toLowerCase())
    if (found !== -1 && (idx === -1 || found < idx)) idx = found
  }
  if (idx === -1) {
    return {
      text: text.length > 400 ? `${text.slice(0, 400)}` : text,
      truncated: text.length > 400,
    }
  }
  const start = Math.max(0, idx - 140)
  const end = Math.min(text.length, idx + 360)
  return { text: text.slice(start, end), truncated: start > 0 || end < text.length }
}

function ResultCard({ doc, tokens }: { doc: SearchDoc; tokens: string[] }) {
  const url = str(doc, "url", "source_url")
  const title = str(doc, "title") ?? url ?? "(untitled)"
  const body = str(doc, "extracted_text", "clean_text", "text") ?? ""
  const language = str(doc, "language")
  const domain = str(doc, "source_domain", "domain")
  const worker = str(doc, "worker")
  const itemId = str(doc, "item_id")
  const jobId = str(doc, "job_id")
  const chars = num(doc, "character_count")
  const createdAt = str(doc, "created_at")

  const snippet = excerpt(body, tokens)

  // A search hit carries both ids, so the card can open the same full parsed
  // article the Job Articles page shows (its `?itemId=` filter selects the one
  // item). Without a job we cannot build that route, so the card stays static.
  const fullContentTo =
    jobId && itemId
      ? `/jobs/${encodeURIComponent(jobId)}/articles?itemId=${encodeURIComponent(itemId)}`
      : null

  return (
    <article className="card p-5 transition hover:border-slate-700">
      <div className="mb-1.5 flex items-start justify-between gap-4">
        {fullContentTo ? (
          <Link
            to={fullContentTo}
            title="Open the full parsed article"
            className="text-base leading-snug font-semibold text-sky-200 hover:text-sky-100 hover:underline"
          >
            {highlightText(title, tokens)}
          </Link>
        ) : (
          <h3 className="text-base leading-snug font-semibold text-sky-200">
            {highlightText(title, tokens)}
          </h3>
        )}
        {url && (
          <a
            href={url}
            target="_blank"
            rel="noreferrer"
            title="Open source page"
            className="shrink-0 rounded-md border border-slate-700 bg-black p-1.5 text-slate-400 shadow-sm transition hover:border-indigo-500 hover:text-sky-500"
          >
            <ExternalLink className="h-3.5 w-3.5" />
          </a>
        )}
      </div>

      {domain && (
        <p className="mb-3 font-mono text-[11px] text-slate-500">{domain}</p>
      )}

      {snippet.text && (
        <p className="text-sm leading-relaxed break-words whitespace-pre-line text-slate-400">
          {snippet.truncated ? "... " : ""}
          {highlightText(snippet.text, tokens)}
          {snippet.truncated ? " ..." : ""}
        </p>
      )}

      <div className="mt-4 flex flex-wrap items-center gap-x-3 gap-y-1.5 border-t border-slate-800/70 pt-3 text-[11px] text-slate-500">
        {itemId && <span className="font-mono">{itemId}</span>}
        {jobId && (
          <Link
            to={`/jobs/${encodeURIComponent(jobId)}`}
            className="font-mono text-indigo-400 hover:text-indigo-300 hover:underline"
          >
            {jobId}
          </Link>
        )}
        {language && (
          <span className="rounded-full border border-slate-700 px-2 py-0.5 text-slate-400">
            {languageLabel(language)}
          </span>
        )}
        {worker && (
          <span className="rounded-full border border-slate-700 px-2 py-0.5 capitalize text-slate-400">
            {worker}
          </span>
        )}
        {chars !== null && <span>{formatNumber(chars)} chars</span>}
        {createdAt && <span>{formatDateTime(createdAt)}</span>}
        {fullContentTo && (
          <Link
            to={fullContentTo}
            className="ml-auto inline-flex items-center gap-1.5 rounded-md border border-sky-500/40 bg-sky-500/10 px-2 py-1 text-[11px] font-medium text-sky-400 transition hover:bg-sky-500/20"
          >
            <FileSearch className="h-3 w-3" />
            View full content
          </Link>
        )}
      </div>
    </article>
  )
}

function SemanticResultCard({ result }: { result: SemanticSearchResponse["results"][number] }) {
  const title = result.title || result.summary || "(untitled article)"
  return (
    <article className="card p-5 transition hover:border-slate-700">
      <div className="mb-1.5 flex items-start justify-between gap-4">
        <div>
          <h3 className="text-base leading-snug font-semibold text-sky-200">{title}</h3>
          {result.summary && result.summary !== title && (
            <p className="mt-2 text-sm leading-relaxed break-words whitespace-pre-line text-slate-400">
              {result.summary}
            </p>
          )}
        </div>
        {result.url && (
          <a
            href={result.url}
            target="_blank"
            rel="noreferrer"
            title="Open source page"
            className="shrink-0 rounded-md border border-slate-700 bg-black p-1.5 text-slate-400 shadow-sm transition hover:border-indigo-500 hover:text-sky-500"
          >
            <ExternalLink className="h-3.5 w-3.5" />
          </a>
        )}
      </div>
      <div className="mt-4 flex flex-wrap items-center gap-x-3 gap-y-1.5 border-t border-slate-800/70 pt-3 text-[11px] text-slate-500">
        {result.item_id && <span className="font-mono">{result.item_id}</span>}
        {result.job_id && (
          <Link
            to={`/jobs/${encodeURIComponent(result.job_id)}`}
            className="font-mono text-indigo-400 hover:text-indigo-300 hover:underline"
          >
            {result.job_id}
          </Link>
        )}
        {result.language && (
          <span className="rounded-full border border-slate-700 px-2 py-0.5 text-slate-400">
            {languageLabel(result.language)}
          </span>
        )}
        {result.category && result.category !== "other" && (
          <span className="rounded-full border border-violet-500/40 bg-violet-500/10 px-2 py-0.5 text-violet-300">
            {result.category.replace(/_/g, " ")}
          </span>
        )}
        <span
          className="rounded-full border border-emerald-500/40 bg-emerald-500/10 px-2 py-0.5 text-emerald-300"
          title="Vector cosine similarity, not a percentage of identical content or a probability."
        >
          {(result.score * 100).toFixed(1)}% similarity
        </span>
        {result.full_content_url && (
          <Link
            to={result.full_content_url}
            className="ml-auto inline-flex items-center gap-1.5 rounded-md border border-sky-500/40 bg-sky-500/10 px-2 py-1 text-[11px] font-medium text-sky-400 transition hover:bg-sky-500/20"
          >
            <FileSearch className="h-3 w-3" />
            View full content
          </Link>
        )}
      </div>
    </article>
  )
}

function numberedPages(total: number, current: number): Array<number | "ellipsis-left" | "ellipsis-right"> {
  if (total <= 9) return Array.from({ length: total }, (_, page) => page)
  const start = Math.max(0, Math.min(current - 4, total - 9))
  const end = start + 9
  const pages: Array<number | "ellipsis-left" | "ellipsis-right"> = []
  if (start > 0) {
    pages.push(0)
    if (start > 1) pages.push("ellipsis-left")
  }
  for (let page = start; page < end; page++) pages.push(page)
  if (end < total) {
    if (end < total - 1) pages.push("ellipsis-right")
    pages.push(total - 1)
  }
  return pages
}

interface SearchBatch {
  keyword: SearchDoc[]
  semantic: SemanticSearchResponse["results"]
  page: number
  offset: number
  total: number
  totalExact: boolean
  hasMore: boolean
}

export default function Search() {
  const [input, setInput] = useState("")
  const [size, setSize] = useState(50)
  const [mode, setMode] = useState<"keyword" | "semantic">("keyword")
  const [query, setQuery] = useState<string | null>(null)
  const [batches, setBatches] = useState<SearchBatch[]>([])
  const [activePage, setActivePage] = useState(0)
  const [loading, setLoading] = useState(false)
  const [error, setError] = useState<string | null>(null)
  const requestId = useRef(0)
  const debounceTimer = useRef<number | null>(null)
  const sizeRef = useRef(size)
  sizeRef.current = size

  const executeSearch = async (
    q: string,
    searchMode = mode,
    resultSize = size,
    offset = 0,
  ) => {
    const currentRequest = ++requestId.current
    const page = Math.floor(offset / resultSize)
    setQuery(q)
    setLoading(true)
    setError(null)
    try {
      if (searchMode === "semantic") {
        const result = await api.semanticSearch(q, resultSize, offset)
        if (currentRequest === requestId.current) {
          const nextPage = {
            keyword: [],
            semantic: result.results,
            page,
            offset: result.offset,
            total: result.total,
            totalExact: result.total_exact,
            hasMore: result.has_more,
          }
          setBatches((previous) => [...previous.filter((item) => item.page !== page), nextPage].sort((a, b) => a.page - b.page))
          setActivePage(page)
        }
      } else {
        const result = await api.searchArticles(q, resultSize, offset)
        if (currentRequest === requestId.current) {
          const nextPage = {
            keyword: result.results,
            semantic: [],
            page,
            offset: result.offset,
            total: result.total,
            totalExact: result.total_exact,
            hasMore: result.has_more,
          }
          setBatches((previous) => [...previous.filter((item) => item.page !== page), nextPage].sort((a, b) => a.page - b.page))
          setActivePage(page)
        }
      }
    } catch (err) {
      if (currentRequest === requestId.current) {
        if (err instanceof ApiError && err.status === 503 && searchMode === "semantic") {
          setError("Smart search is unavailable. Try a normal word search.")
        } else {
          setError(err instanceof Error ? err.message : "Search failed.")
        }
      }
    } finally {
      if (currentRequest === requestId.current) {
        setLoading(false)
      }
    }
  }

  const runSearch = (event?: FormEvent) => {
    event?.preventDefault()
    if (debounceTimer.current !== null) window.clearTimeout(debounceTimer.current)
    const q = input.trim()
    if (q) void executeSearch(q)
  }

  useEffect(() => {
    const q = input.trim()
    if (!q) {
      requestId.current += 1
      setQuery(null)
      setBatches([])
      setActivePage(0)
      setError(null)
      setLoading(false)
      return
    }

    requestId.current += 1
    setLoading(true)
    setError(null)
    debounceTimer.current = window.setTimeout(() => {
      void executeSearch(q, mode, sizeRef.current)
    }, 2000)
    return () => {
      if (debounceTimer.current !== null) window.clearTimeout(debounceTimer.current)
    }
  }, [input, mode])

  const activeResults = batches.find((batch) => batch.page === activePage)
  const visibleItems = activeResults?.keyword ?? []
  const visibleSemantic = activeResults?.semantic ?? []
  const currentCount = visibleItems.length + visibleSemantic.length
  const totalPages = activeResults?.totalExact
    ? Math.max(1, Math.ceil(activeResults.total / size))
    : null
  const lastKnownPage = Math.max(activePage + (activeResults?.hasMore ? 1 : 0), ...batches.map((batch) => batch.page))

  const goToPage = (page: number) => {
    if (page < 0 || (totalPages !== null && page >= totalPages) || loading || !query) return
    const cached = batches.find((batch) => batch.page === page)
    if (cached) {
      setActivePage(page)
      window.scrollTo({ top: 0, behavior: "smooth" })
      return
    }
    if (activeResults?.hasMore || page < activePage) {
      void executeSearch(query, mode, size, page * size)
    }
  }

  const pageNumbers = totalPages !== null
    ? numberedPages(totalPages, activePage)
    : Array.from({ length: lastKnownPage + 1 }, (_, index) => index)

  const tokens = (query ?? "").split(/\s+/).filter((t) => t.length >= 2)

  return (
    <div>
      <PageHeader title="Search" />

      <div className="mb-4 flex gap-2">
        <button
          type="button"
          onClick={() => setMode("keyword")}
          className={cn(
            "inline-flex items-center gap-1.5 rounded-lg border px-3 py-1.5 text-xs font-medium transition",
            mode === "keyword"
              ? "border-indigo-500/50 bg-indigo-500/15 text-indigo-300"
              : "border-slate-800 bg-slate-950 text-slate-400 hover:text-slate-200",
          )}
        >
          <Braces className="h-3.5 w-3.5" />
          Keyword
        </button>
        <button
          type="button"
          onClick={() => setMode("semantic")}
          className={cn(
            "inline-flex items-center gap-1.5 rounded-lg border px-3 py-1.5 text-xs font-medium transition",
            mode === "semantic"
              ? "border-violet-500/50 bg-violet-500/15 text-violet-300"
              : "border-slate-800 bg-slate-950 text-slate-400 hover:text-slate-200",
          )}
          title="Meaning-based matching over article embeddings (multilingual: Amharic + English)"
        >
          <Sparkles className="h-3.5 w-3.5" />
          Semantic
        </button>
      </div>

      <form onSubmit={(e) => void runSearch(e)} className="card mb-6 flex flex-col gap-3 p-4 sm:flex-row sm:items-center">
        <div className="relative flex-1">
          <SearchIcon className="pointer-events-none absolute top-1/2 left-3.5 h-4 w-4 -translate-y-1/2 text-slate-500" />
          <input
            className="input py-2.5 pl-10"
            value={input}
            onChange={(e) => setInput(e.target.value)}
            placeholder={
              mode === "semantic"
                ? "Describe what you are looking for, e.g. rising cost of living"
                : "Search articles, e.g. inflation"
            }
            spellCheck={false}
          />
        </div>
        <select
          aria-label="Result size"
          className="input sm:w-32"
          value={size}
          disabled={loading}
          onChange={(e) => {
            const nextSize = Number(e.target.value)
            sizeRef.current = nextSize
            setSize(nextSize)
            setBatches([])
            setActivePage(0)
            if (query) {
              void executeSearch(query, mode, nextSize, 0)
            } else if (input.trim()) {
              if (debounceTimer.current !== null) window.clearTimeout(debounceTimer.current)
              debounceTimer.current = window.setTimeout(() => {
                void executeSearch(input.trim(), mode, nextSize)
              }, 2000)
            }
          }}
        >
          {[50, 100, 250, 500].map((n) => (
            <option key={n} value={n}>
              {n} results
            </option>
          ))}
        </select>
        <button type="submit" className="btn-primary min-w-36" disabled={loading}>
          {loading ? <Loader2 className="h-4 w-4 animate-spin" /> : <SearchIcon className="h-4 w-4" />}
          Search
        </button>
      </form>

      {error && (
        <div className="mb-6">
          <ErrorBanner message={error} onRetry={() => void runSearch()} />
        </div>
      )}

      {!query && !error && (
        <div className="card">
          <EmptyState
            title="Start typing to search"
            hint={
              mode === "semantic"
                ? "Search by meaning."
                : "Search indexed text."
            }
            icon={<FileSearch className="h-8 w-8" />}
          />
        </div>
      )}

      {loading && query && <LoadingBlock label={`Searching for "${query}"...`} />}

      {mode === "keyword" && activeResults && !loading && (
        <>
          <p className={cn("mb-4 text-sm text-slate-400")}>
            Showing <span className="font-semibold text-slate-200">{currentCount ? `${formatNumber(activeResults.offset + 1)}–${formatNumber(activeResults.offset + currentCount)}` : "0"}</span>{" "}
            of {formatNumber(activeResults.total)} results for{" "}
            <span className="font-mono text-indigo-600">&ldquo;{query}&rdquo;</span>
          </p>
          {visibleItems.length === 0 ? (
            <div className="card">
              <EmptyState
                title="No matches found"
                hint="Try broader terms."
                icon={<FileSearch className="h-8 w-8" />}
              />
            </div>
          ) : (
            <div className="space-y-4">
              {visibleItems.map((doc, i) => (
                <ResultCard key={`${str(doc, "item_id") ?? "item"}-${activeResults.offset + i}`} doc={doc} tokens={tokens} />
              ))}
            </div>
          )}
        </>
      )}

      {mode === "semantic" && activeResults && !loading && (
        <>
          {visibleSemantic.length === 0 ? (
            /* A nonsense or unmatchable query gets an honest "didn't get
               that" — never a list of unrelated articles dressed up as
               matches. */
            <div className="card">
              <EmptyState
                title="No close match"
                hint="Try another topic."
                icon={<Sparkles className="h-8 w-8" />}
              />
            </div>
          ) : (
            <>
              <p className={cn("mb-4 text-sm text-slate-400")}>
                Showing <span className="font-semibold text-slate-200">{currentCount ? `${formatNumber(activeResults.offset + 1)}–${formatNumber(activeResults.offset + currentCount)}` : "0"}</span>{" "}
                semantic results{activeResults.hasMore ? " · more available" : ""} for{" "}
                <span className="font-mono text-violet-400">&ldquo;{query}&rdquo;</span>
              </p>
              <div className="space-y-4">
                {visibleSemantic.map((result, i) => (
                  <SemanticResultCard key={`${result.item_id}-${activeResults.offset + i}`} result={result} />
                ))}
              </div>
            </>
          )}
        </>
      )}

      {activeResults && !loading && (
        <nav aria-label="Search result pages" className="mt-6 flex flex-wrap items-center justify-between gap-3 border-t border-slate-800 py-4">
          <button
            type="button"
            disabled={activePage === 0}
            onClick={() => goToPage(activePage - 1)}
            className="btn-secondary disabled:cursor-not-allowed disabled:opacity-40"
          >
            Previous
          </button>
          <div className="flex flex-wrap items-center justify-center gap-1">
            {pageNumbers.map((page) => {
              if (typeof page !== "number") {
                return <span key={page} className="px-1 text-xs text-slate-500" aria-hidden>…</span>
              }
              const isCurrent = page === activePage
              const hasPage = batches.some((batch) => batch.page === page)
              const isAvailable = totalPages !== null || hasPage || page <= activePage + (activeResults.hasMore ? 1 : 0)
              return (
                <button
                  key={page}
                  type="button"
                  disabled={!isAvailable || loading}
                  aria-current={isCurrent ? "page" : undefined}
                  aria-label={`Page ${page + 1}`}
                  onClick={() => goToPage(page)}
                  className={cn(
                    "h-8 min-w-8 rounded px-2 text-xs tabular-nums transition disabled:cursor-not-allowed disabled:opacity-30",
                    isCurrent
                      ? "bg-sky-500/20 font-semibold text-sky-300 ring-1 ring-sky-500/50"
                      : "text-slate-400 hover:bg-slate-800 hover:text-slate-100",
                  )}
                >
                  {page + 1}
                </button>
              )
            })}
            {totalPages === null && activeResults.hasMore && (
              <span className="px-1 text-xs text-slate-500" aria-hidden>…</span>
            )}
          </div>
          <button
            type="button"
            disabled={loading || (totalPages !== null ? activePage + 1 >= totalPages : !activeResults.hasMore)}
            onClick={() => goToPage(activePage + 1)}
            className="btn-secondary disabled:cursor-not-allowed disabled:opacity-40"
          >
            {loading ? <Loader2 className="h-4 w-4 animate-spin" /> : null}
            Next
          </button>
        </nav>
      )}
    </div>
  )
}
