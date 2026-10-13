import { useCallback, useEffect, useMemo, useRef, useState } from "react"
import { useLocation } from "react-router-dom"
import {
  Archive,
  ChevronDown,
  ChevronLeft,
  ChevronRight,
  Download,
  Eye,
  FileText,
  Folder,
  HardDrive,
  Home,
  Loader2,
  Square,
} from "lucide-react"
import { api, ApiError } from "../api"
import { SelectFilter } from "../components/SelectFilter"
import { useAutoRefresh } from "../useAutoRefresh"
import { useAuth } from "../config"
import type { BucketItemsResponse, JobSummary } from "../types"
import { cn, formatBytes, formatDateTime, formatNumber } from "../utils"
import {
  EmptyState,
  ErrorBanner,
  LoadingBlock,
  Modal,
  Msg,
  PageHeader,
} from "../components/ui"

const TABS = [
  { key: "raw", label: "Raw " },
  { key: "parsed", label: "Parsed " },
  { key: "exports", label: "Exports" },
] as const

type TabKey = (typeof TABS)[number]["key"]

/** Formats the backend can convert on the fly (pdf/docx need extra deps). */
const EXPORT_FORMATS = ["json", "txt", "csv", "html"] as const
type ExportFormat = (typeof EXPORT_FORMATS)[number]
type DownloadFormat = "raw" | ExportFormat

/** Which formats can be downloaded or converted for each storage bucket. */
const FORMATS_BY_TAB: Record<TabKey, readonly DownloadFormat[]> = {
  raw: [],
  parsed: ["json", "csv"],
  exports: ["raw", "json"],
}

const DEFAULT_FORMAT: Record<TabKey, DownloadFormat> = {
  raw: "raw",
  parsed: "json",
  exports: "json",
}

const AUDIO_MIME_TYPES: Record<string, string> = {
  aac: "audio/aac",
  flac: "audio/flac",
  m4a: "audio/mp4",
  mp3: "audio/mpeg",
  oga: "audio/ogg",
  ogg: "audio/ogg",
  opus: "audio/ogg",
  wav: "audio/wav",
  weba: "audio/webm",
}

function audioMimeType(name: string): string | undefined {
  const extension = name.match(/\.([a-z0-9]+)$/i)?.[1].toLowerCase()
  return extension ? AUDIO_MIME_TYPES[extension] : undefined
}

function saveBlob(blob: Blob, filename: string): void {
  const url = URL.createObjectURL(blob)
  const a = document.createElement("a")
  a.href = url
  a.download = filename
  document.body.appendChild(a)
  a.click()
  a.remove()
  setTimeout(() => URL.revokeObjectURL(url), 1000)
}

function storageArchiveFilename(
  bucket: "raw" | "parsed",
  items: BucketItemsResponse["items"],
): string {
  const sites = new Set(items.map((item) => item.site).filter((site): site is string => Boolean(site)))
  const itemIds = new Set(
    items.flatMap((item) => item.object_name.match(/ITEM\d+/i)?.[0].toUpperCase() ?? []),
  )
  const site = sites.size === 1 ? [...sites][0] : "multiple-sites"
  const item = itemIds.size === 1 ? [...itemIds][0] : "multiple-items"
  return `duka-${bucket}_${site}_${item}.zip`
}

function exportArchiveFilename(
  names: string[],
  prefixes: string[],
  currentPrefix: string,
): string {
  const paths = [...prefixes, currentPrefix, ...names]
  const jobFolders = new Map<string, { site: string; job: string }>()
  const sites = new Set<string>()
  for (const path of paths) {
    const parts = path.split("/").filter(Boolean)
    if (parts[0] && !/^JOB\d+$/i.test(parts[0])) sites.add(parts[0])
    if (parts.length >= 2 && /^JOB\d+$/i.test(parts[1])) {
      jobFolders.set(`${parts[0]}/${parts[1]}`, { site: parts[0], job: parts[1] })
    }
  }
  const slug = (value: string) => value.replace(/[^a-zA-Z0-9.-]+/g, "-")
  if (jobFolders.size === 1) {
    const [{ site, job }] = [...jobFolders.values()]
    return `duka-exported_${slug(site)}_${slug(job)}.zip`
  }
  if (sites.size === 1) {
    const [site] = [...sites]
    return `duka-exported_${slug(site)}_multiple-jobs.zip`
  }
  if (sites.size > 1) return "duka-exported_multiple-sites_multiple-jobs.zip"
  return "duka-exported_exports.zip"
}

/**
 * Rows per page. Larger pages than the old 25/50/100/200 because the request is
 * now paged server-side, so a bigger page costs one round trip rather than the
 * user clicking through more pages.
 */
const PAGE_SIZES = [200, 500, 1000]

function storagePageNumbers(pageCount: number, currentPage: number): Array<number | "ellipsis-start" | "ellipsis-end"> {
  if (pageCount <= 7) return Array.from({ length: pageCount }, (_, page) => page)
  if (currentPage < 4) {
    return [...Array.from({ length: 6 }, (_, page) => page), "ellipsis-end", pageCount - 1]
  }
  if (currentPage >= pageCount - 4) {
    return [0, "ellipsis-start", ...Array.from({ length: 6 }, (_, page) => pageCount - 6 + page)]
  }
  return [0, "ellipsis-start", currentPage - 1, currentPage, currentPage + 1, "ellipsis-end", pageCount - 1]
}

/** True for the llm-worker's per-item audit snapshots. */
function isLlmContext(name: string): boolean {
  return name.toLowerCase().includes("llm_context")
}

/** The site + item token that an object belongs to, used to nest a context file
 *  under the parsed item it describes. Works for both the folder layout
 *  (`site/JOB/ITEM.json`) and the older flat one (`site/JOB_ITEM.json`). */
function contextParentKey(name: string, site: string | undefined): string {
  const item = (name.match(/ITEM\d+/i) ?? [""])[0].toUpperCase()
  return `${(site ?? "").toLowerCase()}|${item}`
}

/** Truncate a site label for the dropdown without hiding which one it is. */
function siteLabel(site: string): string {
  return site.length > 28 ? `${site.slice(0, 27)}…` : site
}

/**
 * Exports browse as a folder tree (site -> job id -> item id) instead of a flat
 * object list.
 *
 * An export set is naturally hierarchical and a site is normally covered by
 * several jobs over time, so the useful questions ("what came from bbc.com?",
 * "which items did this job produce?") are one click apart rather than buried
 * in a list of tens of thousands of `*.csv.gz` keys. Each folder shows how much
 * is inside it, which a flat page could not.
 */
function ExportsBrowser({
  jobFilter,
  siteFilter,
  sortOrder,
  pageIndex,
  pageSize,
  onSortOrderChange,
  onPageIndexChange,
  onPageSizeChange,
  onOpen,
  onDownload,
}: {
  jobFilter: string
  siteFilter: string
  sortOrder: "recent" | "oldest"
  pageIndex: number
  pageSize: number
  onSortOrderChange: (order: "recent" | "oldest") => void
  onPageIndexChange: (page: number) => void
  onPageSizeChange: (size: number) => void
  onOpen: (name: string) => void
  onDownload: (names: string[], prefixes: string[], currentPrefix: string) => Promise<void>
}) {
  const [prefix, setPrefix] = useState("")
  const [data, setData] = useState<Awaited<ReturnType<typeof api.browseBucket>> | null>(null)
  const [loading, setLoading] = useState(true)
  const [openingPrefix, setOpeningPrefix] = useState<string | null>(null)
  const [error, setError] = useState<string | null>(null)
  const [selectedFiles, setSelectedFiles] = useState<Set<string>>(new Set())
  const [selectedFolders, setSelectedFolders] = useState<Set<string>>(new Set())
  const [busy, setBusy] = useState(false)
  const [downloadError, setDownloadError] = useState<string | null>(null)
  const selectAllRef = useRef<HTMLInputElement>(null)

  const load = useCallback(async () => {
    try {
      setData(
        await api.browseBucket("exports", {
          prefix,
          job_id: jobFilter === "all" ? "" : jobFilter,
          site: siteFilter,
        }),
      )
      setError(null)
    } catch (e) {
      setError(e instanceof Error ? e.message : "Could not browse exports.")
    } finally {
      setLoading(false)
      setOpeningPrefix(null)
    }
  }, [prefix, jobFilter, siteFilter])

  const openPrefix = (nextPrefix: string) => {
    if (loading) return
    setOpeningPrefix(nextPrefix)
    setLoading(true)
    setPrefix(nextPrefix)
  }

  useEffect(() => {
    setLoading(true)
    void load()
  }, [load])

  useEffect(() => {
    setPrefix("")
    setSelectedFiles(new Set())
    setSelectedFolders(new Set())
  }, [jobFilter, siteFilter])

  const files = data?.files ?? []
  const folders = data?.folders ?? []
  const entries = useMemo(() => {
    const combined = [
      ...folders.map((folder) => ({ kind: "folder" as const, folder, name: folder.name, modified: folder.last_modified })),
      ...files.map((file) => ({ kind: "file" as const, file, name: file.name, modified: file.last_modified })),
    ]
    return combined.sort((a, b) => {
      const aTime = a.modified ? Date.parse(a.modified) : 0
      const bTime = b.modified ? Date.parse(b.modified) : 0
      const timeOrder = sortOrder === "recent" ? bTime - aTime : aTime - bTime
      return timeOrder || a.name.localeCompare(b.name)
    })
  }, [files, folders, sortOrder])
  const totalEntries = entries.length
  const pageCount = Math.ceil(totalEntries / pageSize)
  const firstEntry = totalEntries === 0 ? 0 : pageIndex * pageSize + 1
  const lastEntry = Math.min((pageIndex + 1) * pageSize, totalEntries)
  const pageEntries = entries.slice(pageIndex * pageSize, (pageIndex + 1) * pageSize)
  const visibleFiles = pageEntries.flatMap((entry) => entry.kind === "file" ? [entry.file] : [])
  const visibleFolders = pageEntries.flatMap((entry) => entry.kind === "folder" ? [entry.folder] : [])
  const selectableCount = pageEntries.length
  const selectedCount = selectedFiles.size + selectedFolders.size
  const allSelected = selectableCount > 0 && selectedCount === selectableCount
  const someSelected = selectedCount > 0 && !allSelected

  useEffect(() => {
    if (selectAllRef.current) selectAllRef.current.indeterminate = someSelected
  }, [someSelected])

  useEffect(() => {
    const visibleFileNames = new Set(visibleFiles.map((file) => file.object_name))
    const visibleFolderPaths = new Set(visibleFolders.map((folder) => folder.path))
    setSelectedFiles((previous) => {
      const next = new Set([...previous].filter((name) => visibleFileNames.has(name)))
      return next.size === previous.size ? previous : next
    })
    setSelectedFolders((previous) => {
      const next = new Set([...previous].filter((path) => visibleFolderPaths.has(path)))
      return next.size === previous.size ? previous : next
    })
  }, [visibleFiles, visibleFolders])

  const toggleSelectAll = () => {
    if (allSelected) {
      setSelectedFiles(new Set())
      setSelectedFolders(new Set())
    } else {
      setSelectedFiles(new Set(visibleFiles.map((file) => file.object_name)))
      setSelectedFolders(new Set(visibleFolders.map((folder) => folder.path)))
    }
  }

  const toggleFile = (name: string) => {
    setSelectedFiles((previous) => {
      const next = new Set(previous)
      if (next.has(name)) next.delete(name)
      else next.add(name)
      return next
    })
  }

  const toggleFolder = (path: string) => {
    setSelectedFolders((previous) => {
      const next = new Set(previous)
      if (next.has(path)) next.delete(path)
      else next.add(path)
      return next
    })
  }

  const downloadSelected = async () => {
    if (selectedCount === 0) return
    setBusy(true)
    setDownloadError(null)
    try {
      await onDownload([...selectedFiles], [...selectedFolders], prefix)
    } catch (e) {
      setDownloadError(e instanceof Error ? e.message : "Could not download selected exports.")
    } finally {
      setBusy(false)
    }
  }

  useAutoRefresh({ load, intervalMs: 30000 })

  const segments = prefix.split("/").filter(Boolean)

  return (
    <div className="card overflow-hidden">
      <div className="flex flex-wrap items-center gap-2 px-5 py-4">
        <h2 className="flex items-center gap-2 text-sm font-semibold text-slate-200">
          <Archive className="h-4 w-4 text-sky-400" />
          Exports
        </h2>
        <nav
          aria-label="Export folder path"
          className="flex flex-wrap items-center gap-1 text-xs text-slate-500"
        >
          <button
            type="button"
            onClick={() => openPrefix("")}
            disabled={loading}
            className="inline-flex cursor-pointer items-center gap-1 rounded px-1.5 py-0.5 transition hover:bg-white/5 hover:text-slate-200 disabled:cursor-wait disabled:opacity-50"
          >
            <Home className="h-3 w-3" />
            root
          </button>
          {segments.map((seg, i) => {
            const path = `${segments.slice(0, i + 1).join("/")}/`
            const last = i === segments.length - 1
            return (
              <span key={path} className="flex items-center gap-1">
                <ChevronRight className="h-3 w-3 text-slate-700" />
                {last ? (
                  <span className="font-mono text-slate-300">{seg}</span>
                ) : (
                  <button
                    type="button"
                    onClick={() => openPrefix(path)}
                    disabled={loading}
                    className="cursor-pointer rounded px-1.5 py-0.5 font-mono transition hover:bg-white/5 hover:text-slate-200 disabled:cursor-wait disabled:opacity-50"
                  >
                    {seg}
                  </button>
                )}
              </span>
            )
          })}
        </nav>
        <div className="ml-auto flex flex-wrap items-center gap-3">
          <label className="flex items-center gap-2 text-xs text-slate-500">
            <span>Sort by</span>
            <select
              value={sortOrder}
              onChange={(event) => onSortOrderChange(event.target.value as "recent" | "oldest")}
              className="cursor-pointer rounded-md border border-slate-800 bg-slate-900/80 px-2 py-1.5 text-xs font-medium text-slate-300 focus:border-sky-500/50 focus:outline-none"
              aria-label="Sort exports by last modified"
            >
              <option value="recent">Recent first</option>
              <option value="oldest">Oldest first</option>
            </select>
          </label>
          <p className="text-xs text-slate-500">
            {loading && !data
              ? "Loading…"
              : loading
                ? <span className="inline-flex items-center gap-1.5"><Loader2 className="h-3 w-3 animate-spin" />{openingPrefix ? "Opening folder…" : "Refreshing…"}</span>
                : `${data?.total_folders ?? 0} folder${(data?.total_folders ?? 0) === 1 ? "" : "s"} · ${formatNumber(data?.total_files ?? 0)} file${(data?.total_files ?? 0) === 1 ? "" : "s"}`}
          </p>
        </div>
      </div>

      {error ? (
        <div className="px-5 pb-4">
          <ErrorBanner message={error} onRetry={() => void load()} />
        </div>
      ) : loading && !data ? (
        <LoadingBlock label="Browsing exports…" />
      ) : data && (data.folders.length > 0 || data.files.length > 0) ? (
        <>
          {selectableCount > 0 && (
            <div className="flex flex-wrap items-center gap-3 border-y border-slate-800/70 bg-slate-950/40 px-5 py-3">
              <label className="flex cursor-pointer items-center gap-2 text-xs font-medium text-slate-300">
                <input
                  ref={selectAllRef}
                  type="checkbox"
                  checked={allSelected}
                  onChange={toggleSelectAll}
                  className="h-4 w-4 accent-sky-500"
                  aria-label="Select all folders and exports at this level"
                />
                <span>Select all</span>
              </label>
              {selectedCount > 0 && (
                <span className="text-[11px] text-slate-500">
                  {selectedCount} of {selectableCount} selected
                </span>
              )}
              <div className="ml-auto flex flex-wrap items-center gap-2">
                <button
                  type="button"
                  onClick={() => void downloadSelected()}
                  disabled={selectedCount === 0 || busy}
                  title={selectedCount ? `Download ${selectedCount} selected item${selectedCount === 1 ? "" : "s"} as a compressed ZIP` : "Select folders or exports to download"}
                  className="inline-flex cursor-pointer items-center gap-1.5 rounded-md border border-emerald-500/40 bg-emerald-500/10 px-3 py-1.5 text-xs font-medium text-emerald-500 transition hover:bg-emerald-500/20 disabled:cursor-not-allowed disabled:opacity-50"
                >
                  {busy ? <Loader2 className="h-3.5 w-3.5 animate-spin" /> : <Download className="h-3.5 w-3.5" />}
                  Download ZIP{selectedCount > 0 ? ` (${selectedCount})` : ""}
                </button>
              </div>
            </div>
          )}
          {downloadError && (
            <div className="border-b border-rose-500/20 px-5 py-2">
              <Msg tone="error">{downloadError}</Msg>
            </div>
          )}
          {data.folders.length > 0 && (
            <div className="grid grid-cols-1 gap-2 border-y border-slate-800/70 bg-slate-950/40 px-5 py-4 sm:grid-cols-2 lg:grid-cols-3">
              {visibleFolders.map((folder) => (
                <div
                  key={folder.path}
                  className="flex items-center gap-2 rounded-lg border border-slate-800 bg-slate-900/50 px-3 py-2 transition hover:border-sky-500/50 hover:bg-slate-900"
                >
                  <input
                    type="checkbox"
                    checked={selectedFolders.has(folder.path)}
                    onChange={() => toggleFolder(folder.path)}
                    aria-label={`Select folder ${folder.name}`}
                    className="h-4 w-4 shrink-0 accent-sky-500"
                  />
                  <button
                    type="button"
                    onClick={() => openPrefix(folder.path)}
                    disabled={loading}
                    title={`Open ${folder.path}`}
                    className="flex min-w-0 flex-1 cursor-pointer items-center gap-2 text-left disabled:cursor-wait disabled:opacity-60"
                  >
                    {loading && openingPrefix === folder.path ? (
                      <Loader2 className="h-4 w-4 shrink-0 animate-spin text-sky-400" />
                    ) : (
                      <Folder className="h-4 w-4 shrink-0 text-sky-400" />
                    )}
                    <span className="min-w-0 flex-1">
                      <span className="block truncate font-mono text-xs text-slate-200">
                        {folder.name}
                      </span>
                      <span className="block text-[10px] text-slate-500">
                        {formatNumber(folder.count)} object{folder.count === 1 ? "" : "s"}
                        {folder.size_bytes > 0 && <> · {formatBytes(folder.size_bytes)}</>}
                        <> · {formatDateTime(folder.last_modified)}</>
                      </span>
                    </span>
                    <ChevronRight className="h-3.5 w-3.5 shrink-0 text-slate-600" />
                  </button>
                </div>
              ))}
            </div>
          )}

          {visibleFiles.length > 0 && (
            <div className="table-scroll">
              <table className="w-full min-w-[560px]">
                <thead className="bg-slate-900/40">
                  <tr>
                    <th className="w-10 px-4 py-3">
                      <Square className="h-3.5 w-3.5 text-slate-600" />
                    </th>
                    <th className="px-5 py-3 text-left text-xs font-semibold tracking-wider text-slate-500 uppercase">
                      Item
                    </th>
                    <th className="px-5 py-3 text-left text-xs font-semibold tracking-wider text-slate-500 uppercase">
                      Size
                    </th>
                    <th className="px-5 py-3 text-left text-xs font-semibold tracking-wider text-slate-500 uppercase">
                      Last modified
                    </th>
                    <th className="w-36 px-5 py-3" />
                  </tr>
                </thead>
                <tbody className="divide-y divide-slate-800/60">
                  {visibleFiles.map((file) => (
                    <tr key={file.object_name} className={cn("transition hover:bg-slate-800/30", selectedFiles.has(file.object_name) && "bg-sky-500/5")}>
                      <td className="px-4 py-3">
                        <input
                          type="checkbox"
                          checked={selectedFiles.has(file.object_name)}
                          onChange={() => toggleFile(file.object_name)}
                          aria-label={`Select ${file.object_name}`}
                          className="h-4 w-4 accent-sky-500"
                        />
                      </td>
                      <td data-label="Item" className="px-5 py-3">
                        <button
                          type="button"
                          onClick={() => onOpen(file.object_name)}
                          title={file.object_name}
                          className="max-w-md cursor-pointer truncate font-mono text-xs text-slate-300 hover:text-sky-300 hover:underline"
                        >
                          {file.name}
                        </button>
                      </td>
                      <td data-label="Size" className="px-5 py-3 text-xs whitespace-nowrap text-slate-400">
                        {formatBytes(file.size_bytes)}
                      </td>
                      <td data-label="Last modified" className="px-5 py-3 text-xs whitespace-nowrap text-slate-500">
                        {formatDateTime(file.last_modified)}
                      </td>
                      <td className="px-5 py-3">
                        <div className="flex items-center justify-end gap-1.5">
                          <button
                            type="button"
                            onClick={() => onOpen(file.object_name)}
                            className="inline-flex cursor-pointer items-center gap-1.5 rounded-md border border-sky-500/40 bg-sky-500/10 px-2 py-1 text-[11px] font-medium text-sky-500 transition hover:bg-sky-500/20"
                          >
                            <Eye className="h-3 w-3" />
                            Open
                          </button>
                          <a
                            href={api.getStorageObjectUrl("exports", file.object_name)}
                            download={file.name}
                            title="Download"
                            aria-label={`Download ${file.object_name}`}
                            className="inline-flex cursor-pointer items-center rounded-md border border-emerald-500/40 bg-emerald-500/10 px-2 py-1 text-emerald-500 transition hover:bg-emerald-500/20"
                          >
                            <Download className="h-3 w-3" />
                          </a>
                        </div>
                      </td>
                    </tr>
                  ))}
                </tbody>
              </table>
            </div>
          )}
          <div className="flex flex-wrap items-center justify-between gap-3 border-t border-slate-800/70 bg-slate-950/40 px-5 py-3">
            <select
              value={pageSize}
              onChange={(event) => onPageSizeChange(Number(event.target.value))}
              className="cursor-pointer rounded-md border border-slate-800 bg-slate-900/80 px-2 py-1.5 text-xs font-medium text-slate-300 focus:border-sky-500/50 focus:outline-none"
              aria-label="Exports per page"
            >
              {PAGE_SIZES.map((size) => (
                <option key={size} value={size}>{size} / page</option>
              ))}
            </select>
            <div className="flex flex-wrap items-center gap-3">
              <p className="text-xs text-slate-500">
                Showing {formatNumber(firstEntry)}–{formatNumber(lastEntry)} of {formatNumber(totalEntries)} entries
              </p>
              <div className="flex items-center gap-1">
                <button
                  type="button"
                  onClick={() => onPageIndexChange(Math.max(0, pageIndex - 1))}
                  disabled={pageIndex === 0}
                  aria-label="Previous page"
                  title="Previous page"
                  className="inline-flex cursor-pointer items-center rounded-md border border-slate-800 bg-slate-900/80 px-2 py-1.5 text-xs text-slate-300 transition hover:border-sky-500/40 hover:text-sky-400 disabled:cursor-not-allowed disabled:opacity-40"
                >
                  <ChevronLeft className="h-3.5 w-3.5" />
                </button>
                {storagePageNumbers(pageCount, pageIndex).map((page) =>
                  typeof page === "number" ? (
                    <button
                      key={page}
                      type="button"
                      onClick={() => onPageIndexChange(page)}
                      aria-label={`Page ${page + 1}`}
                      aria-current={page === pageIndex ? "page" : undefined}
                      className={cn(
                        "h-7 min-w-7 rounded px-1.5 font-mono text-xs tabular-nums transition",
                        page === pageIndex
                          ? "bg-sky-500/20 font-semibold text-sky-300 ring-1 ring-sky-500/50"
                          : "text-slate-400 hover:bg-slate-800 hover:text-slate-100",
                      )}
                    >
                      {page + 1}
                    </button>
                  ) : (
                    <span key={page} className="px-1 text-xs text-slate-600" aria-hidden>…</span>
                  ),
                )}
                <button
                  type="button"
                  onClick={() => onPageIndexChange(Math.min(pageCount - 1, pageIndex + 1))}
                  disabled={pageIndex >= pageCount - 1}
                  aria-label="Next page"
                  title="Next page"
                  className="inline-flex cursor-pointer items-center rounded-md border border-slate-800 bg-slate-900/80 px-2 py-1.5 text-xs text-slate-300 transition hover:border-sky-500/40 hover:text-sky-400 disabled:cursor-not-allowed disabled:opacity-40"
                >
                  <ChevronRight className="h-3.5 w-3.5" />
                </button>
              </div>
            </div>
          </div>
        </>
      ) : (
        <EmptyState
          title="No exports here"
          hint="Exports appear after a job's items are exported."
          icon={<Archive className="h-8 w-8" />}
        />
      )}
    </div>
  )
}

export default function Storage() {
  const location = useLocation()
  const { session } = useAuth()
  const isAdmin = session?.user.role === "admin"
  const state = (location.state as { tab?: TabKey } | null) ?? {}
  const stateTab = state.tab
  const [tab, setTab] = useState<TabKey>(() =>
    stateTab === "raw" || stateTab === "parsed" || stateTab === "exports" ? stateTab : "raw",
  )
  const [sortOrder, setSortOrder] = useState<"recent" | "oldest">("recent")
  const [data, setData] = useState<BucketItemsResponse | null>(null)
  const [loading, setLoading] = useState(true)
  const [error, setError] = useState<string | null>(null)
  const [viewer, setViewer] = useState<{
    name: string
    content: string
    pdfUrl?: string
    docxBlob?: Blob
  } | null>(null)
  const [viewLoading, setViewLoading] = useState(false)
  const [viewError, setViewError] = useState<string | null>(null)
  const [batchFormat, setBatchFormat] = useState<DownloadFormat>(DEFAULT_FORMAT.raw)
  const [selected, setSelected] = useState<Set<string>>(new Set())
  const [batchBusy, setBatchBusy] = useState(false)
  const [batchError, setBatchError] = useState<string | null>(null)
  const [jobs, setJobs] = useState<JobSummary[]>([])
  const [jobFilter, setJobFilter] = useState<string>("all")
  const [siteFilter, setSiteFilter] = useState<string>("")
  const [pageIndex, setPageIndex] = useState(0)
  const [pageSize, setPageSize] = useState(200)
  /** Show the LLM context snapshots, nested under their parsed item. Off by
   *  default: they double the parsed listing and are an audit trail, not content. */
  const [showContext, setShowContext] = useState(false)
  const [expandedContext, setExpandedContext] = useState<Set<string>>(new Set())
  const selectAllRef = useRef<HTMLInputElement>(null)
  const docxContainerRef = useRef<HTMLDivElement>(null)

  const canConvert = FORMATS_BY_TAB[tab].length > 0
  const canPreview = tab === "raw" || tab === "parsed"

  useEffect(() => {
    const pdfUrl = viewer?.pdfUrl
    return () => {
      if (pdfUrl) URL.revokeObjectURL(pdfUrl)
    }
  }, [viewer?.pdfUrl])

  useEffect(() => {
    const docxBlob = viewer?.docxBlob
    const container = docxContainerRef.current
    if (!docxBlob || !container || viewLoading) return

    let cancelled = false
    container.replaceChildren()
    void (async () => {
      try {
        const { renderAsync } = await import("docx-preview")
        const rendered = document.createElement("div")
        await renderAsync(docxBlob, rendered, rendered, { ignoreWidth: true })
        if (!cancelled) container.replaceChildren(...Array.from(rendered.childNodes))
      } catch (e) {
        if (!cancelled) {
          container.textContent = e instanceof Error
            ? `Could not render this DOCX: ${e.message}`
            : "Could not render this DOCX."
          container.className = "p-4 text-sm text-red-700"
        }
      }
    })()

    return () => {
      cancelled = true
      container.replaceChildren()
    }
  }, [viewer?.docxBlob, viewLoading])

  // Keep the batch format in sync when switching tabs.
  useEffect(() => {
    setBatchFormat(DEFAULT_FORMAT[tab])
    setBatchError(null)
  }, [tab])

  // The page *is* the result set now - filtering and slicing happen on the
  // server, so there is nothing to slice here.
  const items = data?.items ?? []
  const pagedItems = items
  const totalObjects = Math.max(0, data?.total ?? 0)
  const firstObject = totalObjects === 0 ? 0 : pageIndex * pageSize + 1
  const lastObject = firstObject + items.length - 1
  const pageCount = Math.ceil(totalObjects / pageSize)

  /** Site labels present on the current page, for the filter dropdown. */
  const sites = useMemo(() => {
    const seen = new Set<string>()
    for (const job of jobs) if (job.site_name) seen.add(job.site_name)
    for (const item of items) if (item.site) seen.add(item.site)
    return [...seen].sort()
  }, [items, jobs])

  const siteByJob = useMemo(
    () => new Map(jobs.map((job) => [job.job_id.toUpperCase(), job.site_name ?? ""])),
    [jobs],
  )

  const totalBytes = useMemo(
    () => items.reduce((sum, item) => sum + (item.size_bytes ?? 0), 0),
    [items],
  )

  const toggleContext = (name: string) => {
    setExpandedContext((prev) => {
      const next = new Set(prev)
      if (next.has(name)) next.delete(name)
      else next.add(name)
      return next
    })
  }

  /**
   * Rows to render. In the Parsed tab with LLM context shown, each item's
   * `*_llm_context.json` sibling is nested under it and collapsed until asked
   * for; a context file with no matching item on the page stays its own row
   * rather than disappearing. Other tabs render the page unchanged.
   */
  type StorageRow = {
    item: BucketItemsResponse["items"][number]
    depth: 0 | 1
    hasChildren: boolean
  }
  const renderRows = useMemo<StorageRow[]>(() => {
    const flat: StorageRow[] = pagedItems.map((item) => ({ item, depth: 0, hasChildren: false }))
    if (tab !== "parsed" || !showContext) return flat

    const parents: { item: StorageRow["item"]; children: StorageRow["item"][] }[] = []
    const orphans: StorageRow["item"][] = []
    for (const item of pagedItems) {
      if (isLlmContext(item.object_name)) orphans.push(item)
      else parents.push({ item, children: [] })
    }
    for (const ctx of orphans) {
      const key = contextParentKey(ctx.object_name, ctx.site)
      const parent = parents.find(
        (p) => contextParentKey(p.item.object_name, p.item.site) === key,
      )
      if (parent) parent.children.push(ctx)
      else parents.push({ item: ctx, children: [] })
    }

    const out: StorageRow[] = []
    for (const { item, children } of parents) {
      out.push({ item, depth: 0, hasChildren: children.length > 0 })
      if (children.length > 0 && expandedContext.has(item.object_name)) {
        for (const child of children) out.push({ item: child, depth: 1, hasChildren: false })
      }
    }
    return out
  }, [pagedItems, tab, showContext, expandedContext])

  // Any change to the listing starts from its first page.
  useEffect(() => {
    setPageIndex(0)
  }, [tab, jobFilter, siteFilter, pageSize, sortOrder, showContext])

  // Jobs for the filter dropdown (same scoping as the Jobs page).
  useEffect(() => {
    if (!session) {
      setJobs([])
      return
    }
    let cancelled = false
    const loadJobs = async () => {
      try {
        const res = isAdmin
          ? await api.getAllJobs()
          : await api.getUserJobs(session.user.user_id)
        if (!cancelled) {
          setJobs(
            [...res.jobs].sort((a, b) =>
              (b.created_at ?? "").localeCompare(a.created_at ?? ""),
            ),
          )
        }
      } catch {
        if (!cancelled) setJobs([]) // dropdown just stays empty
      }
    }
    void loadJobs()
    return () => {
      cancelled = true
    }
  }, [session, isAdmin])

  const allSelected = pagedItems.length > 0 && selected.size === pagedItems.length
  const someSelected = selected.size > 0 && !allSelected

  useEffect(() => {
    if (selectAllRef.current) {
      selectAllRef.current.indeterminate = someSelected
    }
  }, [someSelected])

  const toggleSelectAll = () => {
    setSelected(allSelected ? new Set() : new Set(pagedItems.map((i) => i.object_name)))
  }

  const toggleOne = (name: string) => {
    setSelected((prev) => {
      const next = new Set(prev)
      if (next.has(name)) next.delete(name)
      else next.add(name)
      return next
    })
  }

  const downloadSelected = async () => {
    if (selected.size === 0) return
    setBatchBusy(true)
    setBatchError(null)
    try {
      // Raw objects must retain their original bytes. The conversion selector is
      // intentionally unavailable for this tab, so force the server-side raw
      // format even if a previously selected conversion remains in state.
      const format = tab === "raw" ? "raw" : batchFormat
      // LLM context snapshots are never part of a bulk download (server enforces
      // this too) - drop them here so the selection count matches the archive.
      const names = Array.from(selected).filter((name) => !isLlmContext(name))
      if (names.length === 0) {
        setBatchError("Nothing to download (LLM context files are excluded).")
        return
      }
      const downloaded = await api.downloadMany(tab, names, format)
      const selectedItems = pagedItems.filter((item) => names.includes(item.object_name))
      saveBlob(
        downloaded.blob,
        downloaded.filename ?? storageArchiveFilename(tab === "parsed" ? "parsed" : "raw", selectedItems),
      )
    } catch (e) {
      setBatchError(e instanceof Error ? e.message : "Failed to download selection")
    } finally {
      setBatchBusy(false)
    }
  }

  const openObject = useCallback(
    async (name: string) => {
      setViewer({ name, content: "" })
      setViewError(null)
      if (audioMimeType(name)) {
        setViewLoading(false)
        return
      }
      setViewLoading(true)
      try {
        if (name.toLowerCase().endsWith(".pdf")) {
          const { blob } = await api.downloadStorageObject(tab, name)
          const pdf = new Blob([blob], { type: "application/pdf" })
          setViewer({ name, content: "", pdfUrl: URL.createObjectURL(pdf) })
          return
        }
        if (name.toLowerCase().endsWith(".docx")) {
          const { blob } = await api.downloadStorageObject(tab, name)
          setViewer({ name, content: "", docxBlob: blob })
          return
        }
        const text = await api.getStorageObjectText(tab, name)
        let pretty = text
        try {
          pretty = JSON.stringify(JSON.parse(text), null, 2)
        } catch {
          /* not JSON - show raw text */
        }
        setViewer({ name, content: pretty })
      } catch (e) {
        setViewError(e instanceof Error ? e.message : "Failed to open object")
      } finally {
        setViewLoading(false)
      }
    },
    [tab],
  )

  /**
   * Preview a gzipped export by asking the server to convert it to text. A raw
   * read of a `.csv.gz` object would show gzip bytes, not the row it holds.
   */
  const openExportObject = useCallback(async (name: string) => {
    setViewer({ name, content: "" })
    setViewError(null)
    setViewLoading(true)
    try {
      setViewer({ name, content: await api.getStorageExportText("exports", name, "txt") })
    } catch (e) {
      setViewError(e instanceof Error ? e.message : "Failed to open object")
    } finally {
      setViewLoading(false)
    }
  }, [])

  const load = useCallback(async () => {
    // Exports render as a folder tree in ExportsBrowser with its own endpoint,
    // so the flat listing is never fetched for that tab.
    if (tab === "exports") return
    try {
      const res = await api.listBucketItems(tab, {
        limit: pageSize,
        offset: pageIndex * pageSize,
        job_id: jobFilter === "all" ? "" : jobFilter,
        site: siteFilter,
        sort_order: sortOrder,
        include_context: showContext,
      })
      setData(res)
      setError(null)
    } catch (e) {
      if (e instanceof ApiError && e.status === 404) {
        setError("That list is not available.")
      } else {
        setError(e instanceof Error ? e.message : "Could not load this list.")
      }
    } finally {
      setLoading(false)
    }
  }, [tab, pageSize, pageIndex, jobFilter, siteFilter, sortOrder, showContext])

  useEffect(() => {
    void load()
  }, [load])

  // Keep the listing current without a manual refresh button. Storage was the
  // worst page for this: every tick used to re-download the whole bucket.
  useAutoRefresh({ load, intervalMs: 30000 })

  const nextPage = () => {
    if (data?.has_more) setPageIndex((page) => page + 1)
  }

  const prevPage = () => setPageIndex((page) => Math.max(0, page - 1))

  // Drop selections that are no longer visible (filter changed / page reloaded).
  useEffect(() => {
    setSelected((prev) => {
      if (prev.size === 0) return prev
      const visible = new Set(pagedItems.map((i) => i.object_name))
      let changed = false
      const next = new Set<string>()
      for (const name of prev) {
        if (visible.has(name)) next.add(name)
        else changed = true
      }
      return changed ? next : prev
    })
  }, [pagedItems])

  return (
    <div>
      <PageHeader title="Storage" />

      <div className="mb-5 flex flex-wrap items-center gap-3">
        <div className="flex rounded-lg border border-slate-800 bg-slate-900/60 p-1">
          {TABS.map((t) => (
            <button
              key={t.key}
              type="button"
              onClick={() => setTab(t.key)}
              className={cn(
                "cursor-pointer rounded-md px-4 py-2 text-sm font-medium transition",
                tab === t.key
                  ? "bg-sky-500/20 text-sky-500"
                  : "text-slate-400 hover:text-slate-200",
              )}
            >
              {t.label}
            </button>
          ))}
        </div>

        <>
            <SelectFilter
              label="Job"
              value={jobFilter}
              onChange={setJobFilter}
              className="w-52"
              allLabel="All jobs"
              options={[
                { value: "all", label: "All jobs" },
                ...jobs.map((job) => ({
                  value: job.job_id,
                  label: `${job.job_id} · ${job.status}`,
                })),
              ]}
            />

            {/* Site filter. Object names are laid out as SiteName/JobID/ItemID,
                so the site is the first path segment and the server can list just
                that prefix instead of us filtering an already-downloaded page. */}
            <SelectFilter
              label="Site"
              value={siteFilter}
              onChange={setSiteFilter}
              className="w-52"
              allLabel="All sites"
              options={[
                { value: "", label: "All sites" },
                ...sites.map((site) => ({ value: site, label: siteLabel(site) })),
              ]}
            />
        </>

        {tab === "parsed" && (
          <button
            type="button"
            onClick={() => setShowContext((v) => !v)}
            aria-pressed={showContext}
            title="Show the per-item LLM context snapshots. They are grouped under their item and never bulk-downloaded."
            className={cn(
              "ml-auto inline-flex cursor-pointer items-center gap-1.5 rounded-md border px-3 py-1.5 text-xs font-medium transition",
              showContext
                ? "border-amber-500/50 bg-amber-500/15 text-amber-300"
                : "border-slate-700 bg-slate-900/60 text-slate-300 hover:border-slate-500",
            )}
          >
            <FileText className="h-3.5 w-3.5" />
            LLM context
          </button>
        )}
      </div>

      {error && (
        <div className="mb-6">
          <ErrorBanner message={error} onRetry={() => void load()} />
        </div>
      )}

      {tab === "exports" ? (
        <ExportsBrowser
          jobFilter={jobFilter}
          siteFilter={siteFilter}
          sortOrder={sortOrder}
          pageIndex={pageIndex}
          pageSize={pageSize}
          onSortOrderChange={setSortOrder}
          onPageIndexChange={setPageIndex}
          onPageSizeChange={setPageSize}
          onOpen={(name) => void openExportObject(name)}
          onDownload={async (names, prefixes, currentPrefix) => {
            const downloaded = await api.downloadMany(
              "exports", names, "raw", prefixes, currentPrefix,
            )
            saveBlob(
              downloaded.blob,
              downloaded.filename ?? exportArchiveFilename(names, prefixes, currentPrefix),
            )
          }}
        />
      ) : loading && !data ? (
        <LoadingBlock label={`Browsing "${tab}"...`} />
      ) : data ? (
        <div className="card overflow-hidden">
          <div className="flex flex-wrap items-center justify-between gap-3 px-5 py-4">
            <h2 className="flex items-center gap-2 text-sm font-semibold text-slate-200">
              <HardDrive className="h-4 w-4 text-sky-400" />
              <span>{TABS.find((item) => item.key === tab)?.label}</span>
            </h2>
            <div className="flex flex-wrap items-center gap-3">
              <label className="flex items-center gap-2 text-xs text-slate-500">
                <span>Sort by</span>
                <select
                  value={sortOrder}
                  onChange={(e) => setSortOrder(e.target.value as "recent" | "oldest")}
                  className="cursor-pointer rounded-md border border-slate-800 bg-slate-900/80 px-2 py-1.5 text-xs font-medium text-slate-300 focus:border-sky-500/50 focus:outline-none"
                  aria-label="Sort objects by last modified"
                >
                  <option value="recent">Recent first</option>
                  <option value="oldest">Oldest first</option>
                </select>
              </label>
              <p className="text-xs text-slate-500">
                {totalObjects === 0
                  ? "No objects"
                  : `Showing ${formatNumber(firstObject)}–${formatNumber(lastObject)} of ${formatNumber(totalObjects)} objects`}
                {totalBytes > 0 && <> · {formatBytes(totalBytes)}</>}
              </p>
            </div>
          </div>

          {items.length === 0 ? (
            <EmptyState
              title={
                jobFilter !== "all"
                  ? `No objects from ${jobFilter}`
                  : siteFilter
                    ? `No objects from ${siteFilter}`
                    : "No objects found"
              }
              hint="Try another job, site, or sort order."
              icon={<Archive className="h-8 w-8" />}
            />
          ) : (
            <>
              <div className="flex flex-wrap items-center gap-3 border-y border-slate-800/70 bg-slate-950/40 px-5 py-3">
                <label className="flex cursor-pointer items-center gap-2 text-xs font-medium text-slate-300">
                  <input
                    ref={selectAllRef}
                    type="checkbox"
                    checked={allSelected}
                    onChange={toggleSelectAll}
                    className="h-4 w-4 accent-sky-500"
                  />
                  <span className="hidden sm:inline">Select all</span>
                </label>
                {selected.size > 0 && (
                  <span className="text-[11px] text-slate-500">
                    {selected.size} of {pagedItems.length} selected
                  </span>
                )}
                <div className="ml-auto flex flex-wrap items-center gap-2">
                  {canConvert && (
                    <select
                      value={batchFormat}
                      onChange={(e) => setBatchFormat(e.target.value as ExportFormat)}
                      className="cursor-pointer rounded-md border border-slate-800 bg-slate-900/80 px-2 py-1.5 text-xs font-medium text-slate-300 focus:border-sky-500/50 focus:outline-none"
                      aria-label="Download format"
                      title="Format for downloaded files"
                    >
                      {FORMATS_BY_TAB[tab].map((f) => (
                        <option key={f} value={f}>
                          as {f.toUpperCase()}
                        </option>
                      ))}
                    </select>
                  )}
                  <button
                    type="button"
                    onClick={() => void downloadSelected()}
                    disabled={selected.size === 0 || batchBusy}
                    title={
                      selected.size === 0
                        ? "Select items to download"
                        : `Download ${selected.size} item${selected.size === 1 ? "" : "s"}${canConvert ? ` as ${batchFormat.toUpperCase()}` : ""}`
                    }
                    className="inline-flex cursor-pointer items-center gap-1.5 rounded-md border border-emerald-500/40 bg-emerald-500/10 px-3 py-1.5 text-xs font-medium text-emerald-500 transition hover:bg-emerald-500/20 disabled:cursor-not-allowed disabled:opacity-50"
                  >
                    {batchBusy ? <Loader2 className="h-3.5 w-3.5 animate-spin" /> : <Download className="h-3.5 w-3.5" />}
                    Download{selected.size > 0 ? ` (${selected.size})` : ""}
                  </button>
                </div>
              </div>
              {batchError && (
                <div className="border-b border-rose-500/20 px-5 py-2">
                  <Msg tone="error">{batchError}</Msg>
                </div>
              )}
              <div className="table-scroll">
                <table className="w-full min-w-[720px]">
                  <thead className="bg-slate-900/40">
                    <tr>
                      <th className="w-10 px-4 py-3">
                        <Square className="h-3.5 w-3.5 text-slate-600" />
                      </th>
                      <th className="px-5 py-3 text-left text-xs font-semibold tracking-wider text-slate-500 uppercase">
                        Object
                      </th>
                      <th className="px-5 py-3 text-left text-xs font-semibold tracking-wider text-slate-500 uppercase">
                        Size
                      </th>
                      <th className="px-5 py-3 text-left text-xs font-semibold tracking-wider text-slate-500 uppercase">
                        Last modified
                      </th>
                      {/* Raw objects have no openable form and no other row
                          action, so the column is dropped rather than left as
                          an empty gap. */}
                      {canPreview && <th className="w-14 px-5 py-3" />}
                    </tr>
                  </thead>
                  <tbody className="divide-y divide-slate-800/60">
                    {renderRows.map(({ item, depth, hasChildren }) => {
                      // A context file with no matching item on this page stays a
                      // top-level row but is still marked as context, so it is
                      // never downloadable and reads the same wherever it lands.
                      const isContext = isLlmContext(item.object_name)
                      const nested = depth === 1
                      const expanded = expandedContext.has(item.object_name)
                      const site = item.site || (item.job_id ? siteByJob.get(item.job_id.toUpperCase()) : "")
                      const objectLabel = item.object_name.split("/").pop() || item.object_name
                      return (
                        <tr
                          key={item.object_name}
                          className={cn(
                            "transition hover:bg-slate-800/30",
                            selected.has(item.object_name) && "bg-sky-500/5",
                            isContext && "bg-slate-900/40",
                          )}
                        >
                          <td className="px-4 py-3">
                            <div className="flex items-center gap-1">
                              {hasChildren ? (
                                <button
                                  type="button"
                                  onClick={() => toggleContext(item.object_name)}
                                  aria-expanded={expanded}
                                  title={expanded ? "Hide LLM context" : "Show LLM context"}
                                  className="inline-flex cursor-pointer items-center text-slate-500 transition hover:text-slate-200"
                                >
                                  <ChevronDown
                                    className={cn(
                                      "h-3.5 w-3.5 transition-transform",
                                      !expanded && "-rotate-90",
                                    )}
                                  />
                                </button>
                              ) : (
                                <span className="inline-block w-3.5" aria-hidden="true" />
                              )}
                              <input
                                type="checkbox"
                                checked={selected.has(item.object_name)}
                                disabled={isContext}
                                title={
                                  isContext
                                    ? "LLM context files are never bulk-downloaded"
                                    : undefined
                                }
                                onChange={() => toggleOne(item.object_name)}
                                aria-label={`Select ${item.object_name}`}
                                className="h-4 w-4 accent-sky-500 disabled:opacity-40"
                              />
                            </div>
                          </td>
                          <td data-label="Object" className="max-w-md px-5 py-3">
                            <div className={cn("flex items-center gap-2", nested && "pl-5")}>
                              {isContext && (
                                <FileText className="h-3.5 w-3.5 shrink-0 text-slate-600" />
                              )}
                              <p
                                className={cn(
                                  "truncate font-mono text-xs",
                                  isContext ? "text-slate-500" : "text-slate-300",
                                )}
                                title={item.object_name}
                              >
                                {site && <span className="text-sky-400">{site} / </span>}
                                {objectLabel}
                              </p>
                              {isContext && (
                                <span className="shrink-0 rounded-full border border-slate-700 px-1.5 py-0.5 text-[10px] text-slate-500">
                                  llm context
                                </span>
                              )}
                            </div>
                          </td>
                          <td data-label="Size" className="px-5 py-3 text-xs whitespace-nowrap text-slate-400">
                            {formatBytes(item.size_bytes)}
                          </td>
                          <td data-label="Last modified" className="px-5 py-3 text-xs whitespace-nowrap text-slate-500">
                            {formatDateTime(item.last_modified)}
                          </td>
                          {canPreview && (
                            <td className="px-5 py-3">
                              {/* Icon only: the row already names the object, and
                                  the word "Open" widened the column without
                                  adding anything. The label lives in the
                                  tooltip/aria-label instead. */}
                              <div className="flex justify-end">
                                <button
                                  type="button"
                                  onClick={() => void openObject(item.object_name)}
                                  title="Open object"
                                  aria-label={`Open ${item.object_name}`}
                                  className="inline-flex cursor-pointer items-center rounded-md border border-sky-500/40 bg-sky-500/10 p-1.5 text-sky-500 transition hover:bg-sky-500/20"
                                >
                                  <Eye className="h-4 w-4" />
                                </button>
                              </div>
                            </td>
                          )}
                        </tr>
                      )
                    })}
                  </tbody>
                </table>
              </div>
              <div className="flex flex-wrap items-center justify-between gap-3 border-t border-slate-800/70 bg-slate-950/40 px-5 py-3">
                <div className="flex items-center gap-2">
                  <select
                    value={pageSize}
                    onChange={(e) => setPageSize(Number(e.target.value))}
                    className="cursor-pointer rounded-md border border-slate-800 bg-slate-900/80 px-2 py-1.5 text-xs font-medium text-slate-300 focus:border-sky-500/50 focus:outline-none"
                    aria-label="Rows per page"
                  >
                    {PAGE_SIZES.map((s) => (
                      <option key={s} value={s}>
                        {s} / page
                      </option>
                    ))}
                  </select>
                  <button
                    type="button"
                    onClick={prevPage}
                    disabled={pageIndex === 0}
                    aria-label="Previous page"
                    title="Previous page"
                    className="inline-flex cursor-pointer items-center rounded-md border border-slate-800 bg-slate-900/80 px-2 py-1.5 text-xs text-slate-300 transition hover:border-sky-500/40 hover:text-sky-400 disabled:cursor-not-allowed disabled:opacity-40"
                  >
                    <ChevronLeft className="h-3.5 w-3.5" />
                  </button>
                  <div className="flex items-center gap-1">
                    {storagePageNumbers(pageCount, pageIndex).map((page) => (
                      typeof page === "number" ? (
                        <button
                          key={page}
                          type="button"
                          onClick={() => setPageIndex(page)}
                          aria-label={`Page ${page + 1}`}
                          aria-current={page === pageIndex ? "page" : undefined}
                          className={cn(
                            "h-7 min-w-7 rounded px-1.5 font-mono text-xs tabular-nums transition",
                            page === pageIndex
                              ? "bg-sky-500/20 font-semibold text-sky-300 ring-1 ring-sky-500/50"
                              : "text-slate-400 hover:bg-slate-800 hover:text-slate-100",
                          )}
                        >
                          {page + 1}
                        </button>
                      ) : (
                        <span key={page} className="px-1 text-xs text-slate-600" aria-hidden>
                          …
                        </span>
                      )
                    ))}
                  </div>
                  <button
                    type="button"
                    onClick={nextPage}
                    disabled={!data.has_more}
                    aria-label="Next page"
                    title="Next page"
                    className="inline-flex cursor-pointer items-center rounded-md border border-slate-800 bg-slate-900/80 px-2 py-1.5 text-xs text-slate-300 transition hover:border-sky-500/40 hover:text-sky-400 disabled:cursor-not-allowed disabled:opacity-40"
                  >
                    <ChevronRight className="h-3.5 w-3.5" />
                  </button>
                </div>
              </div>
            </>
          )}
        </div>
      ) : null}

      <Modal
        open={viewer !== null}
        onClose={() => {
          setViewer(null)
          setViewError(null)
        }}
        title={viewer?.name ?? ""}
      >
        {viewError ? (
          <ErrorBanner message={viewError} />
        ) : viewLoading || !viewer ? (
          <div className="flex items-center justify-center gap-3 py-10 text-slate-400">
            <Loader2 className="h-5 w-5 animate-spin" />
            <span className="text-sm">Loading object...</span>
          </div>
        ) : (
          <>
            <div className="mb-3 flex items-center justify-between gap-2">
              <span className="text-xs text-slate-500">
                {audioMimeType(viewer.name)
                  ? "Audio preview"
                  : viewer.pdfUrl
                    ? "PDF preview"
                    : viewer.docxBlob
                      ? `${formatBytes(viewer.docxBlob.size)} · DOCX preview`
                      : `${formatBytes(new Blob([viewer.content]).size)} · JSON/text preview`}
              </span>
              <a
                href={api.getStorageObjectUrl(tab, viewer.name)}
                className="btn-primary px-3 py-1.5 text-xs"
              >
                <Download className="h-3.5 w-3.5" />
                Download
              </a>
            </div>
            {audioMimeType(viewer.name) ? (
              <audio
                key={viewer.name}
                controls
                preload="metadata"
                className="w-full"
              >
                <source
                  src={api.getStorageObjectUrl(tab, viewer.name)}
                  type={audioMimeType(viewer.name)}
                />
                Your browser does not support audio playback.
              </audio>
            ) : viewer.pdfUrl ? (
              <iframe
                key={viewer.pdfUrl}
                src={viewer.pdfUrl}
                title={`PDF preview: ${viewer.name}`}
                className="h-[70vh] min-h-[420px] w-full rounded-lg border border-slate-800 bg-slate-950"
              />
            ) : viewer.docxBlob ? (
              <div className="storage-docx-preview h-[70vh] min-h-[420px] overflow-y-auto overflow-x-hidden rounded-lg border border-slate-800 bg-slate-200 p-2">
                <div ref={docxContainerRef} />
              </div>
            ) : (
              <pre className="max-h-[60vh] overflow-auto rounded-lg border border-slate-800 bg-slate-950/80 p-4 font-mono text-[11px] leading-relaxed break-all whitespace-pre-wrap text-slate-300">
                {viewer.content}
              </pre>
            )}
          </>
        )}
      </Modal>
    </div>
  )
}