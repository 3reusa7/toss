import { useEffect, useState } from "react";
import QRCode from "qrcode";

interface Props {
  ticket: string;
  size?: number;
  label?: string;
}

/**
 * Offline, high-contrast, hand-framed SVG QR code for instant phone scanning.
 * Zero external network calls or third-party servers.
 */
export function TicketQrCode({ ticket, size = 104, label }: Props) {
  const [svgMarkup, setSvgMarkup] = useState<string>("");

  useEffect(() => {
    let active = true;
    QRCode.toString(ticket, {
      type: "svg",
      errorCorrectionLevel: "M",
      margin: 1,
      color: {
        dark: "#121416",
        light: "#FFF8E7",
      },
    })
      .then((svg) => {
        if (active) setSvgMarkup(svg);
      })
      .catch(() => {
        if (active) setSvgMarkup("");
      });
    return () => {
      active = false;
    };
  }, [ticket]);

  if (!svgMarkup) return null;

  return (
    <div
      className="flex shrink-0 flex-col items-center gap-1 border-2 bg-[#FFF8E7] p-1.5"
      style={{
        borderColor: "#2E3338",
        borderRadius: "13px 10px 14px 11px / 11px 14px 10px 13px",
        boxShadow: "2px 2px 0 #0B0D0E",
      }}
      title={label ?? ticket}
    >
      <div
        className="overflow-hidden rounded-[6px]"
        style={{ width: size, height: size }}
        aria-label={label ?? "QR code"}
        dangerouslySetInnerHTML={{ __html: svgMarkup }}
      />
      {label && (
        <span className="text-[9.5px] font-bold leading-none text-[#1F2225]">{label}</span>
      )}
    </div>
  );
}
