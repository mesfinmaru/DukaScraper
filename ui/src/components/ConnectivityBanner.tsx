import { Database, Loader2, RefreshCw, WifiOff } from "lucide-react"
import { useState } from "react"
import { browserIsOffline } from "../api"
import { useConnectivityStatus } from "../connectivity"

/**
 * Global connectivity strip, rendered under the header on every authenticated
 * page. It stays hidden while everything is reachable and appears when the
 * browser has no network or the crawler host has no uplink, so the state is
 * visible no matter which page (or action) the user is on.
 */
export function ConnectivityBanner() {
  const connectivity = useConnectivityStatus()
  const [retrying, setRetrying] = useState(false)

  if (!connectivity?.message) return null
  const { state, message, refresh } = connectivity
  const Icon = browserIsOffline() ? WifiOff : Database

  const retry = async () => {
    setRetrying(true)
    try {
      await refresh()
    } finally {
      setRetrying(false)
    }
  }

  return (
    <div
      role="alert"
      className="msg msg-warn connectivity-banner grid w-full grid-cols-[auto_minmax(0,1fr)] items-center rounded-none border-x-0 border-t-0 px-4 py-2 text-xs sm:flex sm:px-6"
    >
      <Icon className="h-4 w-4 shrink-0" />
      <span className="min-w-0">{message}</span>
      <button
        type="button"
        onClick={() => void retry()}
        disabled={retrying || state === "checking"}
        className="col-start-2 ml-0 inline-flex justify-self-end whitespace-nowrap cursor-pointer items-center gap-1.5 rounded-md border px-2.5 py-1 font-medium transition disabled:cursor-not-allowed disabled:opacity-60 sm:ml-auto"
      >
        {retrying ? (
          <Loader2 className="h-3.5 w-3.5 animate-spin" />
        ) : (
          <RefreshCw className="h-3.5 w-3.5" />
        )}
        {retrying ? "Checking…" : "Retry"}
      </button>
    </div>
  )
}
