import type { ButtonHTMLAttributes, ReactNode } from "react";

type Variant = "primary" | "ghost" | "danger" | "soft";

interface Props extends ButtonHTMLAttributes<HTMLButtonElement> {
  variant?: Variant;
  icon?: ReactNode;
  loading?: boolean;
  compact?: boolean;
}

const styles: Record<Variant, string> = {
  primary: "bg-sage text-paper",
  ghost: "bg-transparent text-text-secondary hover:text-text-primary",
  danger: "bg-danger text-paper",
  soft: "bg-sage/15 text-sage-soft",
};

const borders: Record<Variant, string> = {
  primary: "#0B0D0E",
  ghost: "#2E3338",
  danger: "#0B0D0E",
  soft: "#2F7361",
};

export function HandButton({
  children,
  variant = "primary",
  icon,
  loading = false,
  compact = false,
  className = "",
  type = "button",
  disabled,
  ...rest
}: Props) {
  return (
    <button
      type={type}
      disabled={disabled || loading}
      className={[
        "group relative inline-flex select-none items-center justify-center gap-2 font-semibold ink-hover",
        compact ? "px-3 py-1.5 text-xs" : "px-4 py-2.5 text-sm",
        "active:translate-x-[2px] active:translate-y-[2px] active:shadow-inkPressed",
        "disabled:cursor-not-allowed disabled:opacity-50 disabled:active:translate-x-0 disabled:active:translate-y-0",
        styles[variant],
        variant === "primary" || variant === "danger" ? "shadow-ink" : "shadow-none",
        variant === "ghost" ? "hover:bg-white/[0.03]" : "",
        className,
      ].join(" ")}
      style={{ borderRadius: "11px 9px 12px 10px / 10px 12px 9px 11px" }}
      {...rest}
    >
      <span
        aria-hidden
        className="pointer-events-none absolute inset-0 border-2"
        style={{
          borderRadius: "11px 9px 12px 10px / 10px 12px 9px 11px",
          borderColor: borders[variant],
          filter: "url(#toss-ink-wobble)",
        }}
      />
      <span className="relative z-10 flex items-center gap-2">
        {loading ? (
          <svg className="toss-spin" width="14" height="14" viewBox="0 0 24 24" fill="none">
            <path
              d="M12 3c5 0 9 4 9 9"
              stroke="currentColor"
              strokeWidth="2.2"
              strokeLinecap="round"
            />
          </svg>
        ) : (
          icon
        )}
        {children}
      </span>
    </button>
  );
}
