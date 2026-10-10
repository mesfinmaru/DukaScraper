import { useEffect, useState } from "react"
import { ArrowLeft, Loader2, Lock, Mail, ShieldCheck } from "lucide-react"
import { Link, useNavigate } from "react-router-dom"
import { api, ApiError } from "../api"
import { ThemeToggle } from "../theme"
import { Logo } from "../components/Logo"
import { Msg } from "../components/ui"

const INVALID_CODE_MESSAGE = "Invalid code entered. Check it and try again, or request a new code if it has expired."
const RESET_FLOW_SESSION_KEY = "duka.reset-flow.v1"

interface ResetFlowDraft {
  email: string
  expiresAt: number
  resendUntil: number
}

function readResetFlowDraft(): ResetFlowDraft | null {
  try {
    const value = sessionStorage.getItem(RESET_FLOW_SESSION_KEY)
    if (!value) return null
    const draft = JSON.parse(value) as Partial<ResetFlowDraft>
    if (
      typeof draft.email !== "string" ||
      !Number.isFinite(draft.expiresAt) ||
      !Number.isFinite(draft.resendUntil)
    ) return null
    return {
      email: draft.email,
      expiresAt: draft.expiresAt as number,
      resendUntil: draft.resendUntil as number,
    }
  } catch {
    return null
  }
}

function clearResetFlowDraft(): void {
  try {
    sessionStorage.removeItem(RESET_FLOW_SESSION_KEY)
  } catch {
    // Ignore unavailable browser storage.
  }
}

export default function ForgotPasswordPage() {
  const navigate = useNavigate()
  const [initialDraft] = useState(readResetFlowDraft)
  const [step, setStep] = useState<1 | 2 | 3>(initialDraft ? 2 : 1)
  const [email, setEmail] = useState(initialDraft?.email ?? "")
  const [code, setCode] = useState("")
  const [newPassword, setNewPassword] = useState("")
  const [confirmPassword, setConfirmPassword] = useState("")
  const [error, setError] = useState<string | null>(null)
  const [notice, setNotice] = useState<string | null>(null)
  const [busy, setBusy] = useState(false)
  const [expiresAt, setExpiresAt] = useState<number | null>(initialDraft?.expiresAt ?? null)
  const [now, setNow] = useState(Date.now())
  const [resendUntil, setResendUntil] = useState(initialDraft?.resendUntil ?? 0)

  useEffect(() => {
    if (step < 2) return
    const timer = window.setInterval(() => {
      setNow(Date.now())
    }, 1000)
    return () => window.clearInterval(timer)
  }, [step])

  const secondsLeft = expiresAt === null ? 0 : Math.max(0, Math.ceil((expiresAt - now) / 1000))
  const resendIn = Math.max(0, Math.ceil((resendUntil - now) / 1000))
  const countdown = `${Math.floor(secondsLeft / 60)}:${String(secondsLeft % 60).padStart(2, "0")}`

  useEffect(() => {
    try {
      if (step < 2 || !email || expiresAt === null) {
        sessionStorage.removeItem(RESET_FLOW_SESSION_KEY)
        return
      }
      sessionStorage.setItem(
        RESET_FLOW_SESSION_KEY,
        JSON.stringify({ email, expiresAt, resendUntil }),
      )
    } catch {
      // The reset form remains usable when browser storage is unavailable.
    }
  }, [step, email, expiresAt, resendUntil])

  const requestCode = async (e: React.FormEvent) => {
    e.preventDefault()
    setError(null)
    const normalized = email.trim().toLowerCase()
    if (!/^[^@\s]+@[^@\s]+\.[^@\s]+$/.test(normalized)) {
      setError("Enter a valid email address.")
      return
    }
    setBusy(true)
    try {
      const res = await api.forgotPassword(normalized)
      setNotice(res.message)
      const receivedAt = Date.now()
      const expiresIn = res.expires_in_seconds > 0 ? res.expires_in_seconds : 600
      const resendAfter = res.resend_after_seconds > 0 ? res.resend_after_seconds : 60
      setNow(receivedAt)
      setExpiresAt(receivedAt + expiresIn * 1000)
      setResendUntil(receivedAt + resendAfter * 1000)
      setCode("")
      setStep(2)
    } catch (err) {
      setError(err instanceof ApiError ? err.message : "Could not send the code.")
    } finally {
      setBusy(false)
    }
  }

  const verifyCode = async (e: React.FormEvent) => {
    e.preventDefault()
    setError(null)
    if (!/^\d{6}$/.test(code.trim())) {
      setError("Enter the 6-digit reset code.")
      return
    }
    if (expiresAt === null || Date.now() >= expiresAt) {
      setError("That reset code has expired. Request a new code to continue.")
      return
    }
    setBusy(true)
    try {
      await api.verifyResetCode(email.trim().toLowerCase(), code.trim())
      setStep(3)
    } catch (err) {
      setError(
        err instanceof ApiError && (err.status === 400 || err.status === 404)
          ? INVALID_CODE_MESSAGE
          : err instanceof ApiError
            ? err.message
            : INVALID_CODE_MESSAGE,
      )
    } finally {
      setBusy(false)
    }
  }

  const resendCode = async () => {
    if (resendIn > 0 || busy) return
    setBusy(true)
    setError(null)
    try {
      const res = await api.forgotPassword(email.trim().toLowerCase())
      setNotice(res.message)
      setCode("")
      const receivedAt = Date.now()
      const expiresIn = res.expires_in_seconds > 0 ? res.expires_in_seconds : 600
      const resendAfter = res.resend_after_seconds > 0 ? res.resend_after_seconds : 60
      setNow(receivedAt)
      setExpiresAt(receivedAt + expiresIn * 1000)
      setResendUntil(receivedAt + resendAfter * 1000)
      setStep(2)
    } catch (err) {
      setError(err instanceof ApiError ? err.message : "Could not send a new code.")
    } finally {
      setBusy(false)
    }
  }

  const submitNewPassword = async (e: React.FormEvent) => {
    e.preventDefault()
    setError(null)
    if (expiresAt === null || Date.now() >= expiresAt) {
      setError("That reset code has expired. Request a new code to continue.")
      return
    }
    if (newPassword.length < 8) {
      setError("New password must be at least 8 characters.")
      return
    }
    if (newPassword !== confirmPassword) {
      setError("New passwords do not match.")
      return
    }
    setBusy(true)
    try {
      const res = await api.resetPassword(email.trim().toLowerCase(), code.trim(), newPassword)
      setNotice(res.message)
      clearResetFlowDraft()
      navigate("/", { replace: true })
    } catch (err) {
      setError(
        err instanceof ApiError && (err.status === 400 || err.status === 404)
          ? INVALID_CODE_MESSAGE
          : err instanceof ApiError
            ? err.message
            : "Could not save your new password.",
      )
      if (err instanceof ApiError && err.status === 400) {
        setStep(2)
        setNewPassword("")
        setConfirmPassword("")
      }
    } finally {
      setBusy(false)
    }
  }

  return (
    <div className="relative flex min-h-screen items-center justify-center bg-black px-4">
      <div className="absolute top-4 right-4">
        <ThemeToggle />
      </div>
      <div className="w-full max-w-sm">
        <div className="mb-8 flex flex-col items-center gap-3 text-center">
          <Logo className="h-12 w-auto" />
          <div>
            <h1 className="text-lg font-bold tracking-tight text-slate-100">Reset your password</h1>
            <p className="mt-1 text-xs text-slate-400">
              {step === 1
                ? "Enter your account email to receive a reset code."
                : step === 2
                  ? "Enter the 6-digit code we emailed you."
                  : "Choose a new password for your account."}
            </p>
          </div>
        </div>

        <form
          onSubmit={(e) => {
            if (step === 1) void requestCode(e)
            else if (step === 2) void verifyCode(e)
            else void submitNewPassword(e)
          }}
          className="rounded-2xl border border-slate-800 bg-[#050b08] p-6 shadow-2xl space-y-4"
        >
          {error && <Msg tone="error">{error}</Msg>}
          {notice && step !== 3 && <Msg tone="success">{notice}</Msg>}

          {step === 1 && (
            <>
              <div>
                <label htmlFor="fp-email" className="label">
                  Email
                </label>
                <input
                  id="fp-email"
                  type="email"
                  className="input font-mono"
                  value={email}
                  onChange={(e) => setEmail(e.target.value)}
                  placeholder="alice@example.com"
                  autoComplete="email"
                  autoFocus
                  required
                />
              </div>
            </>
          )}

          {step === 2 && (
            <>
              <div>
                <label htmlFor="fp-code" className="label">
                  Reset code
                </label>
                <input
                  id="fp-code"
                  name="one-time-code"
                  className="input text-center font-mono text-lg tracking-[0.4em]"
                  value={code}
                  onChange={(e) => setCode(e.target.value.replace(/\D/g, "").slice(0, 6))}
                  placeholder="••••••"
                  inputMode="numeric"
                  autoComplete="one-time-code"
                  maxLength={6}
                  pattern="[0-9]{6}"
                  autoFocus
                  required
                />
              </div>
            </>
          )}

          {step === 3 && (
            <>
              <div>
                <label htmlFor="fp-new" className="label">
                  New password
                </label>
                <input
                  id="fp-new"
                  type="password"
                  className="input"
                  value={newPassword}
                  onChange={(e) => setNewPassword(e.target.value)}
                  placeholder="Min 8 characters"
                  minLength={8}
                  autoComplete="new-password"
                  autoFocus
                  required
                />
              </div>
              <div>
                <label htmlFor="fp-confirm" className="label">
                  Confirm new password
                </label>
                <input
                  id="fp-confirm"
                  type="password"
                  className="input"
                  value={confirmPassword}
                  onChange={(e) => setConfirmPassword(e.target.value)}
                  placeholder="••••••••"
                  minLength={8}
                  autoComplete="new-password"
                  required
                />
              </div>
            </>
          )}

          {step === 2 && (
            <div className="flex items-center justify-between gap-3 text-xs">
              <p className={secondsLeft > 0 ? "text-slate-500" : "text-amber-500"} aria-live="polite">
                {secondsLeft > 0 ? `Code expires in ${countdown}` : "Code expired"}
              </p>
              <button
                type="button"
                onClick={() => void resendCode()}
                disabled={busy || resendIn > 0}
                className="cursor-pointer text-emerald-500 transition hover:text-emerald-400 disabled:cursor-wait disabled:opacity-50"
              >
                {resendIn > 0 ? `Resend in ${Math.floor(resendIn / 60)}:${String(resendIn % 60).padStart(2, "0")}` : "Resend code"}
              </button>
            </div>
          )}

          {step === 3 && (
            <div className="flex items-center justify-between gap-3 text-xs" aria-live="polite">
              <p className={secondsLeft > 0 ? "text-emerald-500" : "text-amber-500"}>
                {secondsLeft > 0 ? "Code verified. Set your new password below." : "Code expired. Request a new code to continue."}
              </p>
              {secondsLeft === 0 && (
                <button
                  type="button"
                  onClick={() => void resendCode()}
                  disabled={busy || resendIn > 0}
                  className="cursor-pointer text-emerald-500 transition hover:text-emerald-400 disabled:cursor-wait disabled:opacity-50"
                >
                  {resendIn > 0 ? `Request another code in ${Math.floor(resendIn / 60)}:${String(resendIn % 60).padStart(2, "0")}` : "Request another code"}
                </button>
              )}
            </div>
          )}

          <button type="submit" disabled={busy || (step >= 2 && secondsLeft === 0)} className="btn-primary w-full py-2.5">
            {busy ? <Loader2 className="h-4 w-4 animate-spin" /> : step === 1 ? <Mail className="h-4 w-4" /> : step === 2 ? <ShieldCheck className="h-4 w-4" /> : <Lock className="h-4 w-4" />}
            {busy
              ? "Please wait..."
              : step === 1
                ? "Send reset code"
                : step === 2
                  ? "Continue"
                  : "Reset password"}
          </button>

          <Link
            to="/"
            className="flex w-full items-center justify-center gap-1.5 text-xs text-slate-500 transition hover:text-slate-300"
          >
            <ArrowLeft className="h-3.5 w-3.5" />
            Back to sign in
          </Link>
        </form>

        <div className="mt-5 space-y-2.5 px-4 py-3 text-center">
          <p className="flex items-center justify-center gap-1.5 text-[11px] leading-relaxed text-slate-500">
            <Mail className="h-3.5 w-3.5 shrink-0" />
            The reset code expires after 10 minutes.
          </p>
          <p className="flex items-center justify-center gap-1.5 text-[11px] leading-relaxed text-slate-500">
            For security, we never reveal whether an email is registered.
          </p>
        </div>
      </div>
    </div>
  )
}
