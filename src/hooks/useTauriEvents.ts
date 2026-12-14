import { useEffect } from "react";
import { listen } from "@tauri-apps/api/event";
import type {
  FileReadyEvent,
  ProgressEvent,
  SendPrepEvent,
  TransferDoneEvent,
  TransferErrorEvent,
} from "../types/toss";

interface Handlers {
  onProgress: (event: ProgressEvent) => void;
  onSendPrep: (event: SendPrepEvent) => void;
  onFileReady: (event: FileReadyEvent) => void;
  onDone: (event: TransferDoneEvent) => void;
  onError: (event: TransferErrorEvent) => void;
}

export function useTauriEvents(handlers: Handlers) {
  useEffect(() => {
    let cancelled = false;
    const unlisten: Array<() => void> = [];

    const attach = async () => {
      const disposers = await Promise.all([
        listen<ProgressEvent>("toss://progress", (event) => handlers.onProgress(event.payload)),
        listen<SendPrepEvent>("toss://send-prep", (event) => handlers.onSendPrep(event.payload)),
        listen<FileReadyEvent>("toss://file-ready", (event) => handlers.onFileReady(event.payload)),
        listen<TransferDoneEvent>("toss://transfer-done", (event) => handlers.onDone(event.payload)),
        listen<TransferErrorEvent>("toss://transfer-error", (event) => handlers.onError(event.payload)),
      ]);
      if (cancelled) {
        disposers.forEach((dispose) => dispose());
        return;
      }
      unlisten.push(...disposers);
    };

    void attach();

    return () => {
      cancelled = true;
      unlisten.forEach((dispose) => dispose());
    };
    // Handlers are stable through useCallback in App.
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, []);
}
