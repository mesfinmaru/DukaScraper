import { useCallback, useEffect, useId, useLayoutEffect, useRef, useState } from "react"
import { createPortal } from "react-dom"
import { Check, Funnel } from "lucide-react"
import { cn } from "../utils"

export interface FilterOption {
  value: string
  label: string
  count?: number
}

/**
 * Clickable table-header filter.
 *
 * A column header that, when clicked, opens a compact popover listing the
 * distinct values in that column with their row counts. Choosing a value
 * filters the table to rows matching it; picking the active value again
 * clears the filter back to "all" (as does the "All" button in the popover).
 *
 * The popover is rendered through a portal onto document.body and positioned
 * with position:fixed so it is never clipped by the scrollable table wrapper
 * (overflow:auto) or by an overflow-hidden card. It is positioned in a
 * layout effect (before paint) and repositioned on window scroll/resize so
 * it stays anchored to the header as the page moves.
 *
 * Behaviour:
 *  - Clicking the header opens the popover; clicking a value selects it and
 *    closes. Selecting the already-active value clears to "all".
 *  - The header is visually marked when a filter is active, with an
 *    optional activeCount badge showing how many rows the active filter
 *    currently matches.
 *  - Escape closes the popover; clicking outside also closes it.
 *  - Keyboard: ArrowDown/ArrowUp move through the value list, Enter picks
 *    (or opens the popover when it is closed).
 */
export function HeaderFilter({
  label,
  value,
  options,
  onChange,
  activeCount,
  className,
}: {
  label: string
  /** Currently selected filter value, or "" for "all". */
  value: string
  options: readonly FilterOption[]
  onChange: (value: string) => void
  /** Row count shown on the header when a filter is active. Optional. */
  activeCount?: number
  className?: string
}) {
  const [open, setOpen] = useState(false)
  // null = "follow the current selection"; a number = user hovered/arrows.
  const [highlight, setHighlight] = useState<number | null>(null)
  const buttonRef = useRef<HTMLButtonElement>(null)
  const popoverRef = useRef<HTMLDivElement>(null)
  const listId = useId()

  const active = options.find((o) => o.value === value)
  const hasOptions = options.length > 0
  // Derived on render instead of synced by an effect, so opening the popover
  // always highlights the selected value without a cascading re-render.
  const highlightIdx =
    hasOptions ? highlight ?? options.findIndex((o) => o.value === value) : -1

  const choose = useCallback(
    (next: string) => {
      onChange(next)
      setOpen(false)
    },
    [onChange],
  )

  const clear = useCallback(() => {
    if (value !== "") onChange("")
    setOpen(false)
  }, [value, onChange])

  const positionPopover = useCallback(() => {
    if (!buttonRef.current || !popoverRef.current) return
    const rect = buttonRef.current.getBoundingClientRect()
    const popover = popoverRef.current
    const popoverHeight = popover.offsetHeight
    const gap = 4
    let top = rect.bottom + gap
    let left = rect.left
    if (top + popoverHeight > window.innerHeight - 4) {
      top = rect.top - popoverHeight - gap
    }
    if (top < 4) top = 4
    popover.style.left = `${left}px`
    popover.style.top = `${top}px`
  }, [])

  // Position after every render where open/options change. Runs before paint,
  // so the popover never appears at (0,0) or flashes while being measured.
  useLayoutEffect(() => {
    if (!open) return
    positionPopover()
  }, [open, options, positionPopover])

  // Keep the popover anchored when the page scrolls or resizes.
  useEffect(() => {
    if (!open) return
    const handler = () => positionPopover()
    window.addEventListener("scroll", handler, true)
    window.addEventListener("resize", handler)
    return () => {
      window.removeEventListener("scroll", handler, true)
      window.removeEventListener("resize", handler)
    }
  }, [open, positionPopover])

  // Close when a pointer lands outside both the button and the popover.
  useEffect(() => {
    if (!open) return
    const onPointerDown = (e: PointerEvent) => {
      if (
        buttonRef.current?.contains(e.target as Node) ||
        popoverRef.current?.contains(e.target as Node)
      )
        return
      setOpen(false)
    }
    document.addEventListener("pointerdown", onPointerDown)
    return () => document.removeEventListener("pointerdown", onPointerDown)
  }, [open])

  // Keep the highlighted row aligned with the current selection on open:
  // highlightIdx falls back to the selection whenever highlight is null,
  // and toggleOpen resets it on every open/close.

  const toggleOpen = useCallback(() => {
    setHighlight(null)
    setOpen((v) => !v)
  }, [])

  const onKeyDown = useCallback(
    (e: React.KeyboardEvent) => {
      if (e.key === "Escape") {
        setOpen(false)
        return
      }
      if (e.key === "Enter") {
        // preventDefault stops the browser from also firing a button click,
        // which would immediately toggle the popover back closed.
        e.preventDefault()
        if (!open) {
          setOpen(true)
          return
        }
        if (!hasOptions) return
        const opt = options[highlightIdx]
        if (opt) {
          // Picking the already-active value clears the filter ("all").
          if (opt.value === value) clear()
          else choose(opt.value)
        }
        return
      }
      if (e.key === "ArrowDown") {
        e.preventDefault()
        if (!open) {
          setOpen(true)
          return
        }
        if (!hasOptions) return
        setHighlight(Math.min(highlightIdx + 1, options.length - 1))
        return
      }
      if (e.key === "ArrowUp" && open) {
        e.preventDefault()
        if (!hasOptions) return
        setHighlight(Math.max(highlightIdx - 1, 0))
      }
    },
    [open, value, options, highlightIdx, hasOptions, choose, clear],
  )

  const activeBadge = activeCount !== undefined && value !== "" ? activeCount : undefined
  const buttonTitle = activeBadge
    ? `${label}: ${active?.label ?? value} (${activeBadge} rows)`
    : `Click to filter by ${label}`

  return (
    <>
      <button
        ref={buttonRef}
        type="button"
        aria-haspopup="listbox"
        aria-expanded={open}
        aria-controls={open ? listId : undefined}
        onClick={toggleOpen}
        onKeyDown={onKeyDown}
        title={buttonTitle}
        className={cn(
          "group relative flex w-full items-center justify-between gap-1.5 px-3 py-2 text-left",
          open ? "bg-slate-800 text-slate-100" : "hover:bg-slate-800/60",
          className,
        )}
      >
        <span className="flex min-w-0 flex-1 items-center gap-1.5 text-xs font-semibold tracking-wider text-slate-400 uppercase">
          {label}
          {activeBadge !== undefined ? (
            <span className="shrink-0 rounded-full bg-indigo-500/20 px-1.5 py-0.5 text-[10px] font-bold text-indigo-300">
              {activeBadge}
            </span>
          ) : null}
        </span>
        <span className="flex shrink-0 items-center gap-1">
          {activeBadge === undefined ? (
            <Funnel className="h-3 w-3 shrink-0 text-slate-600 group-hover:text-slate-400" aria-hidden />
          ) : null}
        </span>
      </button>

      {open &&
        createPortal(
          <div
            ref={popoverRef}
            id={listId}
            role="listbox"
            aria-label={`Filter by ${label}`}
            className="fixed z-50 max-h-72 w-56 overflow-auto rounded-lg border border-slate-700 bg-slate-900 py-1 shadow-xl"
            style={{ position: "fixed" }}
          >
            <div className="flex items-center justify-between border-b border-slate-800 px-3 py-1.5">
              <span className="text-[11px] font-semibold tracking-wider text-slate-400 uppercase">
                {label}
              </span>
              <button
                type="button"
                onClick={clear}
                className="text-[11px] text-indigo-400 hover:text-indigo-300"
                title="Show all rows"
              >
                All
              </button>
            </div>
            {!hasOptions ? (
              <div className="px-3 py-2 text-[11px] text-slate-500">No values available</div>
            ) : (
              options.map((opt, i) => {
                const isSelected = opt.value === value
                return (
                  <div key={opt.value}>
                    <button
                      type="button"
                      role="option"
                      aria-selected={isSelected}
                      onMouseEnter={() => setHighlight(i)}
                      onClick={() => (isSelected ? clear() : choose(opt.value))}
                      className={cn(
                        "flex w-full cursor-pointer items-center justify-between gap-2 px-3 py-1.5 text-left text-xs",
                        i === highlightIdx ? "bg-slate-800 text-slate-100" : "text-slate-300",
                        isSelected && "text-indigo-300",
                      )}
                    >
                      <span className="flex min-w-0 items-center gap-2">
                        {isSelected ? (
                          <Check className="h-3 w-3 shrink-0 text-indigo-400" aria-hidden />
                        ) : (
                          <span className="w-3 shrink-0" />
                        )}
                        <span className="block min-w-0 flex-1 truncate">{opt.label}</span>
                      </span>
                      {opt.count !== undefined && (
                        <span className="shrink-0 font-mono text-[10px] text-slate-500">
                          {opt.count}
                        </span>
                      )}
                    </button>
                  </div>
                )
              })
            )}
          </div>,
          document.body,
        )}
    </>
  )
}
