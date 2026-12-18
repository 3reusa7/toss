import { useEffect, useRef, useState } from "react";
import { useI18n } from "../../i18n";
import { HandButton } from "./HandButton";
import { IconClose } from "../icons/TossIcons";

interface Props {
  open: boolean;
  onScan: (ticket: string) => void;
  onClose: () => void;
}

interface BarcodeDetectorLike {
  detect(source: HTMLVideoElement): Promise<Array<{ rawValue?: string }>>;
}

declare global {
  interface Window {
    BarcodeDetector?: new (opts: { formats: string[] }) => BarcodeDetectorLike;
  }
}

/**
 * Offline camera QR scanner using WebView's `getUserMedia` + `BarcodeDetector`.
 * Gracefully falls back with a clear message if camera permission or detector API is unavailable.
 */
export function QrScannerModal({ open, onScan, onClose }: Props) {
  const { t } = useI18n();
  const videoRef = useRef<HTMLVideoElement>(null);
  const [status, setStatus] = useState<"scanning" | "unsupported" | "error">("scanning");

  useEffect(() => {
    if (!open) return;
    let cancelled = false;
    let stream: MediaStream | null = null;
    let timer: ReturnType<typeof setInterval> | null = null;

    const start = async () => {
      if (!navigator.mediaDevices?.getUserMedia || !window.BarcodeDetector) {
        setStatus("unsupported");
        return;
      }
      try {
        stream = await navigator.mediaDevices.getUserMedia({
          video: { facingMode: "environment" },
          audio: false,
        });
        if (cancelled) {
          stream.getTracks().forEach((tr) => tr.stop());
          return;
        }
        const video = videoRef.current;
        if (!video) return;
        video.srcObject = stream;
        await video.play();
        setStatus("scanning");

        const detector = new window.BarcodeDetector({ formats: ["qr_code"] });
        timer = setInterval(async () => {
          if (cancelled || !videoRef.current || videoRef.current.readyState < 2) return;
          try {
            const codes = await detector.detect(videoRef.current);
            for (const c of codes) {
              const val = c.rawValue?.trim() ?? "";
              if (val.toUpperCase().startsWith("TOSS-")) {
                onScan(val);
                return;
              }
            }
          } catch {
            // Keep scanning on transient frame errors.
          }
        }, 250);
      } catch {
        if (!cancelled) setStatus("error");
      }
    };

    void start();

    return () => {
      cancelled = true;
      if (timer) clearInterval(timer);
      if (stream) stream.getTracks().forEach((tr) => tr.stop());
    };
  }, [open, onScan]);

  if (!open) return null;

  return (
    <div className="fixed inset-0 z-50 flex items-center justify-center bg-black/80 p-4">
      <div
        className="w-full max-w-[360px] border-2 bg-[#16181A] p-4 shadow-ink"
        style={{
          borderColor: "#3F464D",
          borderRadius: "18px 14px 20px 16px / 16px 20px 14px 18px",
        }}
      >
        <div className="mb-3 flex items-center justify-between">
          <span className="text-sm font-bold text-paper">{t("receive.scanQr")}</span>
          <button
            type="button"
            onClick={onClose}
            aria-label={t("settings.cancel")}
            className="flex h-8 w-8 items-center justify-center text-text-secondary hover:text-paper"
          >
            <IconClose size={18} />
          </button>
        </div>

        <div
          className="relative flex aspect-square w-full items-center justify-center overflow-hidden border-2 bg-[#0D0F10]"
          style={{
            borderColor: "#52A68E",
            borderRadius: "14px 11px 15px 12px / 12px 15px 11px 14px",
          }}
        >
          {status === "scanning" ? (
            <video ref={videoRef} playsInline muted className="h-full w-full object-cover" />
          ) : (
            <p className="px-4 text-center text-xs text-text-secondary">
              {t("receive.pasteCodeTitle")}
            </p>
          )}
        </div>

        <div className="mt-3 flex justify-center">
          <HandButton compact variant="ghost" onClick={onClose}>
            {t("settings.cancel")}
          </HandButton>
        </div>
      </div>
    </div>
  );
}
