import { useState } from "react"
import { useTheme } from "../theme"
import { cn } from "../utils"

/**
 * DukaScraper wordmark.
 *
 * The logo PNG is black-on-transparent, so on dark themes we invert it to
 * render white; on light themes it is used as-is.
 *
 * While the bitmap is still loading — or if it fails outright — this renders
 * the word "DukaScraper" as text at the same visual weight. A brand mark that
 * silently collapses to an empty box while the network is slow reads as a
 * broken app; the text placeholder holds the layout and the identity, and the
 * image replaces it automatically on load without a layout shift.
 */
export function Logo({ className }: { className?: string }) {
  const { theme } = useTheme()
  const dark = theme === "dark"
  const [loaded, setLoaded] = useState(false)
  const [failed, setFailed] = useState(false)

  return (
    <span className={cn("relative inline-flex items-center", className)}>
      {!failed && (
        <img
          src="/duka_logo.png"
          alt="DukaScraper"
          className={cn("h-full w-auto", dark && "invert", !loaded && "invisible")}
          draggable={false}
          onLoad={() => setLoaded(true)}
          onError={() => setFailed(true)}
        />
      )}
      {(!loaded || failed) && (
        <span
          className={cn(
            "absolute inset-0 flex items-center select-none font-semibold tracking-tight",
            "text-slate-100",
          )}
        >
          DukaScraper
        </span>
      )}
    </span>
  )
}