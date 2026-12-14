import type { ReactNode } from "react";

interface Props {
  children: ReactNode;
  className?: string;
  padded?: boolean;
  active?: boolean;
}

export function HandCard({ children, className = "", padded = true, active = false }: Props) {
  return (
    <div
      className={["relative bg-ink-card", className].join(" ")}
      style={{
        borderRadius: "18px 14px 20px 16px / 15px 19px 14px 18px",
        boxShadow: "3px 3px 0px #0B0D0E",
      }}
    >
      <span
        aria-hidden
        className="pointer-events-none absolute inset-0 border-2"
        style={{
          borderRadius: "18px 14px 20px 16px / 15px 19px 14px 18px",
          borderColor: active ? "#3F464D" : "#2E3338",
          filter: "url(#toss-ink-wobble)",
        }}
      />
      <div className={padded ? "relative p-5" : "relative"}>{children}</div>
    </div>
  );
}
