import { createContext, useCallback, useContext, useEffect, useState } from "react"
import { api, API_UNAVAILABLE_MESSAGE, browserIsOffline, NO_CONNECTION_MESSAGE } from "./api"

/**
 * Live connectivity for the application shell.
 *
 * The crawl form performs its own crawler-host connectivity check because that
 * check is specific to starting a crawl. The global banner only reports browser
 * and API availability so unrelated pages never mention crawling.
 */
export type ConnectivityState = "checking" | "online" | "offline"

export interface ConnectivityInfo {
  state: ConnectivityState
  /** True only when the application backend is reachable. */
  ready: boolean
  latencyMs: number | null
  /** Human message to show when not ready, else null. */
  message: string | null
  /** Probe again immediately (e.g. after the user reconnects). */
  refresh: () => Promise<void>
}

export const ConnectivityContext = createContext<ConnectivityInfo | null>(null)

export function useConnectivityStatus(): ConnectivityInfo | null {
  return useContext(ConnectivityContext)
}

const POLL_MS = 20000

export function useConnectivity(pollMs: number = POLL_MS): ConnectivityInfo {
  const [state, setState] = useState<ConnectivityState>("checking")
  const [latencyMs, setLatencyMs] = useState<number | null>(null)

  const refresh = useCallback(async () => {
    if (browserIsOffline()) {
      setLatencyMs(null)
      setState("offline")
      return
    }
    try {
      await api.health()
      setLatencyMs(null)
      setState("online")
    } catch {
      setLatencyMs(null)
      setState("offline")
    }
  }, [])

  useEffect(() => {
    void refresh()
    const timer = setInterval(() => void refresh(), pollMs)
    const onOnline = () => void refresh()
    const onOffline = () => void refresh()
    window.addEventListener("online", onOnline)
    window.addEventListener("offline", onOffline)
    return () => {
      clearInterval(timer)
      window.removeEventListener("online", onOnline)
      window.removeEventListener("offline", onOffline)
    }
  }, [refresh, pollMs])

  const message =
    state === "offline"
      ? browserIsOffline()
        ? NO_CONNECTION_MESSAGE
        : API_UNAVAILABLE_MESSAGE
      : null

  return { state, ready: state === "online", latencyMs, message, refresh }
}
