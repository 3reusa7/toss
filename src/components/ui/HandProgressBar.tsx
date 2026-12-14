interface Props {
  percent: number;
  tone?: "sage" | "amber";
  height?: number;
  className?: string;
}

export function HandProgressBar({ percent, tone = "sage", height = 26, className = "" }: Props) {
  const clamped = Math.max(0, Math.min(100, Number.isFinite(percent) ? percent : 0));
  const fill = tone === "sage" ? "bg-sage" : "bg-amber";
  const hatch = tone === "sage" ? "url(#toss-hatch)" : "url(#toss-hatch-amber)";

  return (
    <div
      className={["relative w-full overflow-hidden", className].join(" ")}
      style={{
        height,
        borderRadius: "999px",
        background: "#141618",
        boxShadow: "inset 0 0 0 2px #2E3338",
      }}
      role="progressbar"
      aria-valuenow={Math.round(clamped)}
      aria-valuemin={0}
      aria-valuemax={100}
    >
      <div
        className={["relative h-full overflow-hidden transition-[width] duration-200 ease-out", fill].join(
          " ",
        )}
        style={{ width: `${clamped}%`, borderRadius: "999px", minWidth: clamped > 0 ? 18 : 0 }}
      >
        <svg className="absolute inset-0 h-full w-full" aria-hidden preserveAspectRatio="none">
          <rect x="0" y="0" width="100%" height="100%" fill={hatch} />
        </svg>
      </div>
    </div>
  );
}
