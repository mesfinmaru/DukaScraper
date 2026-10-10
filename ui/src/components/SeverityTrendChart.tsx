import { CartesianGrid, Line, LineChart, ResponsiveContainer, Tooltip, XAxis, YAxis } from "recharts"

export interface SeverityPoint {
  /** Severity level, 1 (low) to 5 (critical). */
  level: number
  /** Value plotted at this level — a raw count or a percentage share. */
  value: number
}

/**
 * Compact line chart for a severity distribution across levels 1-5.
 *
 * Shared by the Analytics "By severity" card (raw counts) and the Dashboard
 * "Threat severity" card (share of the total, in %). They only differ in what
 * they plot and the axis suffix, so the styling lives here once.
 */
export function SeverityTrendChart({
  data,
  color = "var(--chart-warning)",
  unit = "",
}: {
  data: SeverityPoint[]
  color?: string
  unit?: string
}) {
  const points = data.map((d) => ({ name: `S${d.level}`, value: d.value }))
  const max = Math.max(...points.map((p) => p.value), 0)
  // A flat all-zero series would otherwise draw an invisible line on a 0-0 axis.
  const domainMax = max > 0 ? Math.ceil(max) : 1

  return (
    <div className="h-40 w-full">
      <ResponsiveContainer width="100%" height="100%">
        <LineChart data={points} margin={{ top: 8, right: 14, bottom: 0, left: -16 }}>
          <CartesianGrid strokeDasharray="3 3" stroke="var(--chart-grid)" vertical={false} />
          <XAxis
            dataKey="name"
            stroke="var(--chart-axis)"
            tick={{ fontSize: 11 }}
            tickLine={false}
            axisLine={false}
          />
          <YAxis
            stroke="var(--chart-axis)"
            tick={{ fontSize: 11 }}
            tickLine={false}
            axisLine={false}
            width={40}
            domain={[0, domainMax]}
            allowDecimals={unit === "%"}
            unit={unit}
          />
          <Tooltip
            contentStyle={{
              background: "var(--chart-tooltip-bg)",
              border: "1px solid var(--chart-tooltip-border)",
              borderRadius: 8,
              fontSize: 12,
              color: "var(--chart-tooltip-text)",
            }}
            labelStyle={{ color: "var(--chart-tooltip-label)" }}
          />
          <Line
            type="monotone"
            dataKey="value"
            stroke={color}
            strokeWidth={2}
            dot={{ r: 3, fill: color }}
            activeDot={{ r: 5 }}
            unit={unit}
          />
        </LineChart>
      </ResponsiveContainer>
    </div>
  )
}
