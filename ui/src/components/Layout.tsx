import { useCallback, useEffect, useRef, useState } from "react"
import { NavLink, Outlet, useLocation } from "react-router-dom"
import {
  Activity,
  BarChart3,
  BellRing,
  HardDrive,
  LayoutDashboard,
  LogOut,
  Menu,
  Rocket,
  Search,
  ShieldCheck,
  UserRound,
  Users,
  Waypoints,
} from "lucide-react"
import { api } from "../api"
import { ConnectivityContext, useConnectivity } from "../connectivity"
import { useAuth } from "../config"
import { DEFAULT_REFRESH_MS, useAutoRefresh } from "../useAutoRefresh"
import { cn } from "../utils"
import { ThemeToggle } from "../theme"
import { ConnectivityBanner } from "./ConnectivityBanner"
import { HealthPill } from "./HealthPill"
import { Logo } from "./Logo"
import { useConfirm } from "./ui"

const NAV_ITEMS = [
  { to: "/", label: "Dashboard", icon: LayoutDashboard, end: true },
  { to: "/new-crawl", label: "New Crawl", icon: Rocket, end: false },
  { to: "/jobs", label: "Jobs", icon: Waypoints, end: false },
  { to: "/search", label: "Search", icon: Search, end: false },
  { to: "/storage", label: "Storage", icon: HardDrive, end: false },
  { to: "/analytics", label: "Analytics", icon: BarChart3, end: false },
  { to: "/alerts", label: "Alerts", icon: BellRing, end: false },
]

const ADMIN_NAV_ITEMS = [
  { to: "/monitoring", label: "Monitoring", icon: Activity, end: false },
  { to: "/users", label: "Users", icon: Users, end: false },
]

function SidebarContent({ onNavigate }: { onNavigate?: () => void }) {
  const { session } = useAuth()
  const isAdmin = session?.user.role === "admin"
  const navItems = [...NAV_ITEMS, ...(isAdmin ? ADMIN_NAV_ITEMS : [])]
  // Keep the unread count in the navigation so it remains visible on every
  // page without competing with the account and health controls in the header.
  // Split by kind because they answer different questions: a threat count is
  // content needing review, a system count is the platform misbehaving. Both
  // are red (deeper red for system incidents) so an alert badge always reads
  // as red, matching the Alerts page, while staying tellable apart.
  const [unread, setUnread] = useState({ threat: 0, system: 0 })
  const loadUnread = useCallback(async () => {
    try {
      const data = await api.getUnreadAlerts()
      setUnread({ threat: data.threat, system: data.system })
    } catch {
      /* keep the last known count rather than flashing zero */
    }
  }, [])
  const unreadTotal = unread.threat + unread.system
  useAutoRefresh({ load: loadUnread, intervalMs: DEFAULT_REFRESH_MS })

  return (
    <div className="flex h-full flex-col">
      <div className="flex items-center px-4 py-4">
        <Logo className="h-9 w-auto" />
      </div>

      <nav className="flex-1 space-y-0.5 px-2 py-1">
        {navItems.map((item) => (
          <NavLink
            key={item.to}
            to={item.to}
            end={item.end}
            onClick={onNavigate}
            className={({ isActive }) =>
              cn(
                "flex items-center gap-2.5 rounded-md border border-transparent px-2.5 py-1.5 text-[13px] leading-5 font-medium transition",
                isActive
                  ? "bg-indigo-600 text-white shadow-[0_0_16px_rgba(34,197,94,0.35)] ring-1 ring-emerald-300/30"
                  : "text-gray-400 hover:bg-white/5 hover:text-gray-100",
              )
            }
          >
            <item.icon className="h-3.5 w-3.5 shrink-0" />
            {item.label}
            {item.to === "/alerts" &&
              (unreadTotal > 0 ? (
                // Counters live inside the nav row rather than floating outside
                // it, so the number is anchored to the item it describes and
                // the row's right edge stays put as counts change.
                <span className="ml-auto flex items-center gap-1">
                  {unread.system > 0 && (
                    <span
                      title={`${unread.system} unread system incident${unread.system === 1 ? "" : "s"}`}
                      className="rounded-full bg-rose-600 px-1.5 py-0.5 text-[10px] font-bold leading-4 text-white"
                    >
                      {unread.system > 99 ? "99+" : unread.system}
                    </span>
                  )}
                  {unread.threat > 0 && (
                    <span
                      title={`${unread.threat} unread threat alert${unread.threat === 1 ? "" : "s"}`}
                      className="rounded-full bg-rose-500/90 px-1.5 py-0.5 text-[10px] font-bold leading-4 text-white"
                    >
                      {unread.threat > 99 ? "99+" : unread.threat}
                    </span>
                  )}
                </span>
              ) : (
                // Rendered even at zero so the label does not shift sideways
                // every time the badge appears or clears.
                <span className="ml-auto w-8" aria-hidden="true" />
              ))}
          </NavLink>
        ))}
      </nav>
    </div>
  )
}

export function Layout() {
  const { session, logout } = useAuth()
  const connectivity = useConnectivity()
  const location = useLocation()
  const { confirm, confirmDialog } = useConfirm()
  const [sidebarOpen, setSidebarOpen] = useState(false)
  const [accountOpen, setAccountOpen] = useState(false)
  const accountRef = useRef<HTMLDivElement>(null)
  const [online, setOnline] = useState<boolean | null>(null)

  const signOut = async () => {
    const ok = await confirm({
      title: "Sign out?",
      message: "You will need to sign in again to continue.",
      confirmLabel: "Sign out",
      tone: "danger",
    })
    if (ok) logout()
  }

  useEffect(() => {
    setSidebarOpen(false)
  }, [location.pathname])

  useEffect(() => {
    if (!accountOpen) return
    const closeOnOutsideClick = (event: PointerEvent) => {
      if (!accountRef.current?.contains(event.target as Node)) setAccountOpen(false)
    }
    const closeOnEscape = (event: KeyboardEvent) => {
      if (event.key === "Escape") setAccountOpen(false)
    }
    document.addEventListener("pointerdown", closeOnOutsideClick)
    document.addEventListener("keydown", closeOnEscape)
    return () => {
      document.removeEventListener("pointerdown", closeOnOutsideClick)
      document.removeEventListener("keydown", closeOnEscape)
    }
  }, [accountOpen])

  useEffect(() => {
    let cancelled = false
    const check = async () => {
      try {
        await api.health()
        if (!cancelled) setOnline(true)
      } catch {
        if (!cancelled) setOnline(false)
      }
    }
    void check()
    const t = setInterval(check, 20000)
    return () => {
      cancelled = true
      clearInterval(t)
    }
  }, [])

  return (
    <ConnectivityContext.Provider value={connectivity}>
    <div className="flex min-h-screen">
      <aside className="sticky top-0 hidden h-screen w-56 shrink-0 flex-col border-r border-slate-800/70 bg-[#050b08] md:flex">
        <SidebarContent />
      </aside>

      {sidebarOpen && (
        <div className="fixed inset-0 z-40 md:hidden">
          <div
            className="absolute inset-0 bg-gray-900/50 backdrop-blur-sm"
            onClick={() => setSidebarOpen(false)}
          />
          <aside className="absolute inset-y-0 left-0 w-56 border-r border-slate-800/70 bg-[#050b08]">
            <button
              type="button"
              aria-label="Close menu"
              onClick={() => setSidebarOpen(false)}
              className="absolute top-4 right-3 rounded-md p-1.5 text-gray-400 transition hover:bg-white/10 hover:text-white"
            >
              <Menu className="h-4 w-4 rotate-90" />
            </button>
            <SidebarContent onNavigate={() => setSidebarOpen(false)} />
          </aside>
        </div>
      )}

      <div className="flex min-w-0 flex-1 flex-col pt-12 md:pt-0">
        <header className="fixed inset-x-0 top-0 z-30 flex h-12 shrink-0 items-center gap-2 border-b border-slate-800/70 bg-black/90 px-3 backdrop-blur md:sticky md:inset-x-auto md:top-0 md:h-14 md:gap-3 md:px-6">
          <button
            type="button"
            aria-label="Open menu"
            onClick={() => setSidebarOpen(true)}
            className="rounded-md p-1.5 text-slate-400 transition hover:bg-slate-900 hover:text-slate-100 md:hidden"
          >
            <Menu className="h-5 w-5" />
          </button>

          <div className="ml-auto flex min-w-0 items-center gap-2 sm:gap-3">
            <HealthPill online={online} />
            <ThemeToggle />
            <span className="hidden h-6 w-px bg-slate-800 sm:block" />
            {session && (
              <div ref={accountRef} className="relative shrink-0">
                <button
                  type="button"
                  aria-haspopup="dialog"
                  aria-expanded={accountOpen}
                  aria-controls="account-popover"
                  onClick={() => setAccountOpen((open) => !open)}
                  title={`Account: ${session.user.full_name} (${session.user.username})`}
                  className="inline-flex max-w-[min(50vw,220px)] cursor-pointer items-center gap-2 rounded-full border border-slate-800 bg-slate-950 px-2 py-2 text-xs font-medium text-slate-200 shadow-sm sm:px-3 sm:py-1.5"
                >
                  {session.user.role === "admin" ? (
                    <>
                      <UserRound className="h-4 w-4 shrink-0 text-indigo-500 sm:hidden" />
                      <ShieldCheck className="hidden h-3.5 w-3.5 shrink-0 text-violet-500 sm:block" />
                    </>
                  ) : (
                    <UserRound className="h-4 w-4 shrink-0 text-indigo-500 sm:h-3.5 sm:w-3.5" />
                  )}
                  <span className="hidden truncate font-mono sm:inline">{session.user.username}</span>
                </button>
                {accountOpen && (
                  <div
                    id="account-popover"
                    role="dialog"
                    aria-label="Account details"
                    className="absolute right-0 top-full z-50 mt-2 w-72 max-w-[calc(100vw-1.5rem)] rounded-lg border border-slate-700 bg-slate-950 p-4 text-slate-100 shadow-xl"
                  >
                    <div className="flex min-w-0 items-start gap-3">
                      <UserRound className="mt-0.5 h-4 w-4 shrink-0 text-indigo-400" />
                      <div className="min-w-0">
                        <p className="break-words text-sm font-semibold">{session.user.full_name}</p>
                        <p className="mt-0.5 truncate font-mono text-xs text-slate-400">@{session.user.username}</p>
                      </div>
                    </div>
                    <dl className="mt-3 border-t border-slate-800 pt-3 text-xs">
                      <dt className="text-slate-500">Email</dt>
                      <dd className="mt-1 break-all text-slate-300">{session.user.email || "Not available"}</dd>
                    </dl>
                    <button
                      type="button"
                      onClick={() => void signOut()}
                      className="btn-danger mt-4 w-full cursor-pointer justify-center rounded-md px-3 py-2 text-sm"
                    >
                      <LogOut className="h-3.5 w-3.5" />
                      Sign out
                    </button>
                  </div>
                )}
              </div>
            )}
          </div>
        </header>

        <ConnectivityBanner />

        <main className="mx-auto w-full max-w-7xl flex-1 px-4 py-5 sm:px-6 lg:px-7">
          <Outlet />
        </main>
      </div>
      {confirmDialog}
    </div>
    </ConnectivityContext.Provider>
  )
}
