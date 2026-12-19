import { useCallback, useEffect, useRef, useState } from "react";
import { invoke } from "@tauri-apps/api/core";
import { getCurrentWindow } from "@tauri-apps/api/window";
import { getCurrentWebview } from "@tauri-apps/api/webview";
import type { UnlistenFn } from "@tauri-apps/api/event";
import { open } from "@tauri-apps/plugin-dialog";
import { readText, writeText } from "@tauri-apps/plugin-clipboard-manager";

import { Sidebar } from "./components/Sidebar";
import { Titlebar } from "./components/Titlebar";
import { MobileBottomNav, MobileHeader } from "./components/MobileNav";
import { SendView } from "./components/SendView";
import { ReceiveView, type ReceivePhase } from "./components/ReceiveView";
import { ArchiveView } from "./components/ArchiveView";
import { SettingsView } from "./components/SettingsView";
import { SketchFilterDefs } from "./components/ui/SketchFilterDefs";
import { useTauriEvents } from "./hooks/useTauriEvents";
import {
  parseAppError,
  useI18n,
  type AppErrorPayload,
  type LanguagePreference,
  type TranslationKey,
} from "./i18n";
import type {
  AppSettings,
  ArchiveRecord,
  CollectionPreview,
  FileReadyEvent,
  NetDiagnosticsSnapshot,
  ProgressEvent,
  ReadyFile,
  SendPrepEvent,
  SendSession,
  TransferErrorEvent,
  View,
} from "./types/toss";

const viewTitleKeys: Record<View, TranslationKey> = {
  send: "nav.send",
  receive: "nav.receive",
  archive: "nav.archive",
  settings: "nav.settings",
};

export default function App() {
  const { dir, preference, setLanguage, syncFromSettings, t, formatError } = useI18n();

  const [view, setView] = useState<View>("send");
  const [maximized, setMaximized] = useState(false);
  const [errorPayload, setErrorPayload] = useState<AppErrorPayload | null>(null);
  const [busy, setBusy] = useState<string | null>(null);
  const [dragging, setDragging] = useState(false);
  const [copied, setCopied] = useState(false);

  const [targetDir, setTargetDir] = useState("");
  const [autoOpenFolder, setAutoOpenFolder] = useState(false);
  const [singleUseTicket, setSingleUseTicket] = useState(true);
  const [lanOnly, setLanOnly] = useState(false);
  const [zeroTrace, setZeroTrace] = useState(false);
  const [customRelayUrl, setCustomRelayUrl] = useState("");
  const [settingsSaved, setSettingsSaved] = useState(false);

  const [archive, setArchive] = useState<ArchiveRecord[]>([]);
  const [archiveBusy, setArchiveBusy] = useState<string | null>(null);
  const [archiveErrorPayload, setArchiveErrorPayload] = useState<AppErrorPayload | null>(null);
  const [archiveQuery, setArchiveQuery] = useState("");

  const [sendSession, setSendSession] = useState<SendSession | null>(null);
  const [sendProgress, setSendProgress] = useState<ProgressEvent | null>(null);
  const [sendPrep, setSendPrep] = useState<SendPrepEvent | null>(null);
  const [sendPaused, setSendPaused] = useState(false);
  const [sendLockOpen, setSendLockOpen] = useState(false);
  const [sendPassword, setSendPassword] = useState("");

  const [recvPhase, setRecvPhase] = useState<ReceivePhase>("idle");
  const [ticket, setTicket] = useState("");
  const [recvPassword, setRecvPassword] = useState("");
  const [resumeTransferId, setResumeTransferId] = useState<string | null>(null);
  const [preview, setPreview] = useState<CollectionPreview | null>(null);
  const [recvProgress, setRecvProgress] = useState<ProgressEvent | null>(null);
  const [netDiagnostics, setNetDiagnostics] = useState<Record<string, NetDiagnosticsSnapshot>>({});
  const [readyFiles, setReadyFiles] = useState<ReadyFile[]>([]);
  const [paused, setPaused] = useState(false);

  const sendIdRef = useRef<string | null>(null);
  const recvIdRef = useRef<string | null>(null);
  const targetDirRef = useRef("");
  const autoOpenRef = useRef(false);
  const sendPasswordRef = useRef("");
  const copyTimer = useRef<ReturnType<typeof setTimeout> | null>(null);
  const clipClearTimer = useRef<ReturnType<typeof setTimeout> | null>(null);
  const archiveErrorTimer = useRef<ReturnType<typeof setTimeout> | null>(null);
  const savedTimer = useRef<ReturnType<typeof setTimeout> | null>(null);
  const readyFilesMapRef = useRef<Map<number, ReadyFile>>(new Map());
  const readyFlushTimerRef = useRef<ReturnType<typeof setTimeout> | null>(null);
  const archiveQueryRef = useRef("");

  useEffect(() => {
    targetDirRef.current = targetDir;
  }, [targetDir]);

  useEffect(() => {
    autoOpenRef.current = autoOpenFolder;
  }, [autoOpenFolder]);

  useEffect(() => {
    sendPasswordRef.current = sendPassword;
  }, [sendPassword]);

  const toggleMaximize = useCallback(async () => {
    try {
      const win = getCurrentWindow();
      await win.toggleMaximize();
      setMaximized(await win.isMaximized());
    } catch {
      // Ignored on mobile platforms without desktop window controls.
    }
  }, []);

  useEffect(() => {
    let disposed = false;
    let unlisten: UnlistenFn | null = null;
    try {
      const win = getCurrentWindow();
      void win
        .isMaximized()
        .then((val) => {
          if (!disposed) setMaximized(val);
        })
        .catch(() => undefined);
      void win
        .onResized(async () => {
          if (!disposed) {
            try {
              setMaximized(await win.isMaximized());
            } catch {
              // Ignored on mobile.
            }
          }
        })
        .then((fn) => {
          if (disposed) fn();
          else unlisten = fn;
        })
        .catch(() => undefined);
    } catch {
      // Ignored on mobile platforms.
    }
    return () => {
      disposed = true;
      unlisten?.();
    };
  }, []);

  const error = formatError(errorPayload);
  const archiveError = formatError(archiveErrorPayload);

  const refreshArchive = useCallback(async () => {
    try {
      const rows = await invoke<ArchiveRecord[]>("get_archive", {
        query: archiveQueryRef.current || null,
      });
      setArchive(rows);
    } catch (err) {
      setErrorPayload(parseAppError(err));
    }
  }, []);

  useEffect(() => {
    const boot = async () => {
      try {
        const loaded = await invoke<AppSettings>("get_settings");
        setTargetDir(loaded.download_dir);
        setAutoOpenFolder(Boolean(loaded.auto_open_folder));
        setSingleUseTicket(loaded.single_use_ticket ?? true);
        setLanOnly(Boolean(loaded.lan_only));
        setZeroTrace(Boolean(loaded.zero_trace));
        setCustomRelayUrl(loaded.custom_relay_url ?? "");
        syncFromSettings(loaded.language);
      } catch (err) {
        setErrorPayload(parseAppError(err));
      }
      await refreshArchive();
    };
    void boot();
    return () => {
      if (copyTimer.current) clearTimeout(copyTimer.current);
      if (clipClearTimer.current) clearTimeout(clipClearTimer.current);
      if (archiveErrorTimer.current) clearTimeout(archiveErrorTimer.current);
      if (savedTimer.current) clearTimeout(savedTimer.current);
      if (readyFlushTimerRef.current) clearTimeout(readyFlushTimerRef.current);
    };
  }, [refreshArchive, syncFromSettings]);

  useEffect(() => {
    if (view !== "archive") return;
    const timer = setTimeout(() => {
      archiveQueryRef.current = archiveQuery.trim();
      void refreshArchive();
    }, 180);
    return () => clearTimeout(timer);
  }, [view, archiveQuery, refreshArchive]);

  const openPath = useCallback(async (path: string) => {
    try {
      await invoke("open_path", { path });
    } catch (err) {
      setErrorPayload(parseAppError(err));
    }
  }, []);

  const clearReadyFiles = useCallback(() => {
    readyFilesMapRef.current.clear();
    if (readyFlushTimerRef.current) {
      clearTimeout(readyFlushTimerRef.current);
      readyFlushTimerRef.current = null;
    }
    setReadyFiles([]);
  }, []);

  const resetReceive = useCallback(() => {
    const prevId = recvIdRef.current;
    recvIdRef.current = null;
    setResumeTransferId(null);
    setRecvPhase("idle");
    setPreview(null);
    setTicket("");
    setRecvPassword("");
    setRecvProgress(null);
    if (prevId) {
      setNetDiagnostics((prev) => {
        if (!(prevId in prev)) return prev;
        const next = { ...prev };
        delete next[prevId];
        return next;
      });
    }
    clearReadyFiles();
    setPaused(false);
    setErrorPayload(null);
  }, [clearReadyFiles]);

  const onProgress = useCallback((event: ProgressEvent) => {
    if (event.transfer_id === sendIdRef.current) {
      setSendProgress(event);
      setSendPaused(event.state === "PAUSED");
    }
    if (event.transfer_id === recvIdRef.current) {
      setRecvProgress(event);
      setPaused(event.state === "PAUSED");
      setRecvPhase("active");
    }
  }, []);

  const onSendPrep = useCallback((event: SendPrepEvent) => {
    setSendPrep(event);
  }, []);

  const onFileReady = useCallback((event: FileReadyEvent) => {
    if (event.transfer_id !== recvIdRef.current) return;
    const map = readyFilesMapRef.current;
    if (map.has(event.index)) return;
    map.set(event.index, {
      file_name: event.file_name,
      relative_path: event.relative_path,
      full_path: event.full_path,
      index: event.index,
    });
    if (map.size > 250) {
      const oldestKey = map.keys().next().value;
      if (oldestKey !== undefined) map.delete(oldestKey);
    }
    const flush = () => {
      readyFlushTimerRef.current = null;
      // Keep React state bounded to recent/active items; ReceiveView only displays 50 rows.
      setReadyFiles(Array.from(readyFilesMapRef.current.values()));
    };
    if (map.size <= 50) {
      flush();
    } else if (!readyFlushTimerRef.current) {
      readyFlushTimerRef.current = setTimeout(flush, 120);
    }
  }, []);

  const onDone = useCallback(
    (event: { transfer_id: string; status: string; target_dir: string | null }) => {
      if (event.transfer_id === recvIdRef.current) {
        if (event.status === "COMPLETED") {
          setRecvPhase("done");
          setPaused(false);
          setRecvPassword("");
          setErrorPayload(null);
          if (autoOpenRef.current) {
            const dest = event.target_dir || targetDirRef.current;
            if (dest) void openPath(dest);
          }
        } else if (event.status === "CANCELED") {
          resetReceive();
        } else {
          setPaused(true);
        }
        void refreshArchive();
      }
      if (event.transfer_id === sendIdRef.current) {
        if (event.status === "COMPLETED") {
          sendIdRef.current = null;
          setSendSession(null);
          setSendProgress(null);
          setSendPaused(false);
          setSendPassword("");
          setSendLockOpen(false);
          setNetDiagnostics((prev) => {
            if (!(event.transfer_id in prev)) return prev;
            const next = { ...prev };
            delete next[event.transfer_id];
            return next;
          });
          void refreshArchive();
        } else if (event.status === "CANCELED") {
          sendIdRef.current = null;
          setSendSession(null);
          setSendProgress(null);
          setSendPaused(false);
          setNetDiagnostics((prev) => {
            if (!(event.transfer_id in prev)) return prev;
            const next = { ...prev };
            delete next[event.transfer_id];
            return next;
          });
          void refreshArchive();
        }
      }
    },
    [refreshArchive, openPath, resetReceive],
  );

  const onError = useCallback(
    (event: TransferErrorEvent) => {
      const payload: AppErrorPayload = { code: event.code, params: event.params };
      if (event.transfer_id === recvIdRef.current) {
        setErrorPayload(payload);
        setPaused(true);
        void refreshArchive();
      } else if (event.transfer_id === sendIdRef.current) {
        setErrorPayload(payload);
      }
    },
    [refreshArchive],
  );

  const onNetDiagnostics = useCallback((snap: NetDiagnosticsSnapshot) => {
    setNetDiagnostics((prev) => ({
      ...prev,
      [snap.transfer_id]: snap,
    }));
  }, []);

  useTauriEvents({ onProgress, onSendPrep, onFileReady, onDone, onError, onNetDiagnostics });

  const writeTicketWithAutoClear = useCallback(async (ticketText: string) => {
    await writeText(ticketText);
    if (clipClearTimer.current) clearTimeout(clipClearTimer.current);
    clipClearTimer.current = setTimeout(() => {
      void readText()
        .then((current) => {
          if (current === ticketText) {
            return writeText("");
          }
          return undefined;
        })
        .catch(() => undefined);
    }, 60_000);
  }, []);

  const flashCopied = useCallback(() => {
    setCopied(true);
    if (copyTimer.current) clearTimeout(copyTimer.current);
    copyTimer.current = setTimeout(() => setCopied(false), 1800);
  }, []);

  const flashArchiveError = useCallback((payload: AppErrorPayload) => {
    setArchiveErrorPayload(payload);
    if (archiveErrorTimer.current) clearTimeout(archiveErrorTimer.current);
    archiveErrorTimer.current = setTimeout(() => setArchiveErrorPayload(null), 3200);
  }, []);

  const flashSaved = useCallback(() => {
    setSettingsSaved(true);
    if (savedTimer.current) clearTimeout(savedTimer.current);
    savedTimer.current = setTimeout(() => setSettingsSaved(false), 1800);
  }, []);

  const startSend = useCallback(
    async (paths: string[]) => {
      if (paths.length === 0) return;
      setErrorPayload(null);
      setBusy("send");
      setSendPrep(null);
      try {
        const pw = sendPasswordRef.current.trim() || null;
        const session = await invoke<SendSession>("start_send", { paths, password: pw });
        sendIdRef.current = session.transfer_id;
        setSendSession(session);
        setSendProgress(null);
        setSendPaused(false);
        setSendPassword("");
        setSendLockOpen(false);
        setView("send");
        void refreshArchive();
      } catch (err) {
        setErrorPayload(parseAppError(err));
      } finally {
        setSendPrep(null);
        setBusy(null);
      }
    },
    [refreshArchive],
  );

  useEffect(() => {
    let disposed = false;
    let unlisten: UnlistenFn | null = null;
    const attach = async () => {
      try {
        const dispose = await getCurrentWebview().onDragDropEvent((event) => {
          if (event.payload.type === "over" || event.payload.type === "enter") {
            setDragging(true);
          } else if (event.payload.type === "drop") {
            setDragging(false);
            const paths = event.payload.paths;
            if (paths && paths.length > 0) void startSend(paths);
          } else {
            setDragging(false);
          }
        });
        if (disposed) {
          dispose();
          return;
        }
        unlisten = dispose;
      } catch {
        // Drag-and-drop listeners are desktop-only.
      }
    };
    void attach();
    return () => {
      disposed = true;
      unlisten?.();
    };
  }, [startSend]);

  const pickFiles = useCallback(async () => {
    try {
      const picked = await open({ multiple: true, title: t("dialog.pickFiles") });
      if (Array.isArray(picked)) await startSend(picked);
      else if (typeof picked === "string") await startSend([picked]);
    } catch (err) {
      setErrorPayload(parseAppError(err));
    }
  }, [startSend, t]);

  const pickFolderForSend = useCallback(async () => {
    try {
      const picked = await open({ directory: true, multiple: true, title: t("dialog.pickFolder") });
      if (Array.isArray(picked)) await startSend(picked);
      else if (typeof picked === "string") await startSend([picked]);
    } catch (err) {
      setErrorPayload(parseAppError(err));
    }
  }, [startSend, t]);

  const pauseSend = useCallback(async () => {
    const current = sendIdRef.current;
    if (!current) return;
    try {
      await invoke("pause_transfer", { transferId: current });
      setSendPaused(true);
    } catch (err) {
      setErrorPayload(parseAppError(err));
    }
  }, []);

  const resumeSend = useCallback(async () => {
    const current = sendIdRef.current;
    if (!current) return;
    try {
      await invoke("resume_send", { transferId: current });
      setSendPaused(false);
    } catch (err) {
      setErrorPayload(parseAppError(err));
    }
  }, []);

  const stopSend = useCallback(async () => {
    const current = sendIdRef.current;
    if (!current) return;
    try {
      await invoke("cancel_transfer", { transferId: current });
    } catch (err) {
      setErrorPayload(parseAppError(err));
    }
    sendIdRef.current = null;
    setSendSession(null);
    setSendProgress(null);
    setSendPrep(null);
    setSendPaused(false);
    void refreshArchive();
  }, [refreshArchive]);

  const copyTicket = useCallback(async () => {
    if (!sendSession) return;
    try {
      await writeTicketWithAutoClear(sendSession.ticket);
      flashCopied();
    } catch (err) {
      setErrorPayload(parseAppError(err));
    }
  }, [sendSession, writeTicketWithAutoClear, flashCopied]);

  const pasteTicket = useCallback(async () => {
    try {
      const text = await readText();
      if (text) setTicket(text.trim());
    } catch (err) {
      setErrorPayload(parseAppError(err));
    }
  }, []);

  const previewTicket = useCallback(
    async (pwOverride?: string, ticketOverride?: string) => {
      const value = (ticketOverride ?? ticket).trim();
      if (value.length < 8) return;
      setErrorPayload(null);
      setBusy("preview");
      try {
        const pw = (pwOverride ?? recvPassword).trim() || null;
        const data = await invoke<CollectionPreview>("preview_ticket", {
          ticket: value,
          password: pw,
        });
        setPreview(data);
        setTicket(data.ticket);
        setPaused(false);
        clearReadyFiles();
        if (data.locked && !data.unlocked) {
          setRecvPhase("password");
        } else {
          setRecvPhase("preview");
        }
      } catch (err) {
        setErrorPayload(parseAppError(err));
      } finally {
        setBusy(null);
      }
    },
    [ticket, recvPassword, clearReadyFiles],
  );

  const unlockAndProceed = useCallback(async () => {
    if (resumeTransferId) {
      setErrorPayload(null);
      setBusy("receive");
      try {
        await invoke<string>("start_receive", {
          ticket: preview?.ticket ?? ticket,
          targetDir,
          transferId: resumeTransferId,
          password: recvPassword.trim() || null,
        });
        recvIdRef.current = resumeTransferId;
        setResumeTransferId(null);
        setPaused(false);
        setRecvPhase("active");
        void refreshArchive();
      } catch (err) {
        setErrorPayload(parseAppError(err));
      } finally {
        setBusy(null);
      }
      return;
    }
    await previewTicket(recvPassword);
  }, [resumeTransferId, preview, ticket, targetDir, recvPassword, refreshArchive, previewTicket]);

  const pickTargetDir = useCallback(async () => {
    try {
      const picked = await open({
        directory: true,
        defaultPath: targetDir || undefined,
        title: t("dialog.pickSaveFolder"),
      });
      if (typeof picked === "string") setTargetDir(picked);
    } catch (err) {
      setErrorPayload(parseAppError(err));
    }
  }, [targetDir, t]);

  const persistSettings = useCallback(
    async (next: AppSettings) => {
      setBusy("settings");
      setErrorPayload(null);
      try {
        await invoke("update_settings", { settings: next });
        flashSaved();
      } catch (err) {
        setErrorPayload(parseAppError(err));
      } finally {
        setBusy(null);
      }
    },
    [flashSaved],
  );

  const currentSettings = useCallback(
    (overrides?: Partial<AppSettings>): AppSettings => ({
      download_dir: targetDir,
      auto_open_folder: autoOpenFolder,
      single_use_ticket: singleUseTicket,
      lan_only: lanOnly,
      zero_trace: zeroTrace,
      language: preference,
      custom_relay_url: customRelayUrl,
      ...overrides,
    }),
    [targetDir, autoOpenFolder, singleUseTicket, lanOnly, zeroTrace, preference, customRelayUrl],
  );

  const pickAndSaveSettingsDir = useCallback(async () => {
    try {
      const picked = await open({
        directory: true,
        defaultPath: targetDir || undefined,
        title: t("dialog.pickSaveFolder"),
      });
      if (typeof picked === "string") {
        setTargetDir(picked);
        await persistSettings(currentSettings({ download_dir: picked }));
      }
    } catch (err) {
      setErrorPayload(parseAppError(err));
    }
  }, [targetDir, currentSettings, persistSettings, t]);

  const changeLanguage = useCallback(
    async (next: LanguagePreference) => {
      setLanguage(next);
      await persistSettings(currentSettings({ language: next }));
    },
    [setLanguage, currentSettings, persistSettings],
  );

  const toggleAutoOpen = useCallback(
    async (next: boolean) => {
      setAutoOpenFolder(next);
      await persistSettings(currentSettings({ auto_open_folder: next }));
    },
    [currentSettings, persistSettings],
  );

  const toggleSingleUse = useCallback(
    async (next: boolean) => {
      setSingleUseTicket(next);
      await persistSettings(currentSettings({ single_use_ticket: next }));
    },
    [currentSettings, persistSettings],
  );

  const toggleLanOnly = useCallback(
    async (next: boolean) => {
      setLanOnly(next);
      await persistSettings(currentSettings({ lan_only: next }));
    },
    [currentSettings, persistSettings],
  );

  const toggleZeroTrace = useCallback(
    async (next: boolean) => {
      setZeroTrace(next);
      await persistSettings(currentSettings({ zero_trace: next }));
    },
    [currentSettings, persistSettings],
  );

  const saveCustomRelay = useCallback(
    async (nextUrl: string) => {
      const clean = nextUrl.trim();
      setCustomRelayUrl(clean);
      await persistSettings(currentSettings({ custom_relay_url: clean }));
    },
    [currentSettings, persistSettings],
  );

  const beginReceive = useCallback(async () => {
    if (!preview) return;
    setErrorPayload(null);
    setBusy("receive");
    clearReadyFiles();
    setPaused(false);
    try {
      const id = await invoke<string>("start_receive", {
        ticket: preview.ticket,
        targetDir,
        transferId: null,
        password: recvPassword.trim() || null,
      });
      recvIdRef.current = id;
      setRecvProgress({
        transfer_id: id,
        current_file: preview.items[0]?.name ?? "",
        file_index: 1,
        total_files: preview.total_files,
        file_percent: 0,
        bytes_done: 0,
        total_bytes: preview.total_bytes,
        speed_bps: 0,
        is_relay: false,
        state: "ACTIVE",
      });
      setRecvPhase("active");
      void refreshArchive();
    } catch (err) {
      setErrorPayload(parseAppError(err));
    } finally {
      setBusy(null);
    }
  }, [preview, targetDir, recvPassword, refreshArchive, clearReadyFiles]);

  const pauseReceive = useCallback(async () => {
    const id = recvIdRef.current;
    if (!id) return;
    setPaused(true);
    try {
      await invoke("pause_transfer", { transferId: id });
    } catch (err) {
      setErrorPayload(parseAppError(err));
    }
  }, []);

  const cancelReceive = useCallback(async () => {
    const id = recvIdRef.current;
    if (!id) {
      resetReceive();
      return;
    }
    try {
      await invoke("cancel_transfer", { transferId: id });
      resetReceive();
      void refreshArchive();
    } catch (err) {
      setErrorPayload(parseAppError(err));
    }
  }, [resetReceive, refreshArchive]);

  const resumeReceive = useCallback(async () => {
    const id = recvIdRef.current;
    if (!id) return;
    setErrorPayload(null);
    setBusy("receive");
    try {
      await invoke<string>("start_receive", {
        ticket: preview?.ticket ?? ticket,
        targetDir,
        transferId: id,
        password: recvPassword.trim() || null,
      });
      setPaused(false);
      setRecvPhase("active");
      void refreshArchive();
    } catch (err) {
      setErrorPayload(parseAppError(err));
      if (preview?.locked && !recvPassword.trim()) {
        setResumeTransferId(id);
        setRecvPhase("password");
      }
    } finally {
      setBusy(null);
    }
  }, [preview, ticket, targetDir, recvPassword, refreshArchive]);

  const resumeRecord = useCallback(
    async (record: ArchiveRecord) => {
      setArchiveBusy(record.id);
      setErrorPayload(null);
      try {
        const data = await invoke<CollectionPreview>("get_transfer_preview", {
          transferId: record.id,
        });
        const dirName = record.target_dir || targetDir;
        setTargetDir(dirName);
        setPreview(data);
        setTicket(data.ticket);
        clearReadyFiles();
        setPaused(false);
        setRecvProgress({
          transfer_id: record.id,
          current_file: data.items[0]?.name ?? "",
          file_index: 1,
          total_files: data.total_files,
          file_percent: 0,
          bytes_done: record.bytes_transferred,
          total_bytes: data.total_bytes,
          speed_bps: 0,
          is_relay: false,
          state: "ACTIVE",
        });
        recvIdRef.current = record.id;
        setView("receive");

        if (record.locked) {
          setResumeTransferId(record.id);
          setRecvPassword("");
          setRecvPhase("password");
          return;
        }

        setRecvPhase("active");
        await invoke<string>("start_receive", {
          ticket: data.ticket,
          targetDir: dirName,
          transferId: record.id,
          password: null,
        });
        void refreshArchive();
      } catch (err) {
        setErrorPayload(parseAppError(err));
      } finally {
        setArchiveBusy(null);
      }
    },
    [targetDir, refreshArchive, clearReadyFiles],
  );

  const openArchiveRecord = useCallback(
    async (record: ArchiveRecord) => {
      setArchiveBusy(record.id);
      setArchiveErrorPayload(null);
      try {
        await invoke("open_archive_transfer", { transferId: record.id });
      } catch (err) {
        flashArchiveError(parseAppError(err));
      } finally {
        setArchiveBusy(null);
      }
    },
    [flashArchiveError],
  );

  const clearArchive = useCallback(async () => {
    try {
      await invoke("clear_archive");
      await refreshArchive();
    } catch (err) {
      setErrorPayload(parseAppError(err));
    }
  }, [refreshArchive]);

  const changeView = useCallback((next: View) => {
    setView(next);
    setErrorPayload(null);
    setArchiveErrorPayload(null);
  }, []);

  return (
    <div dir={dir} className="flex h-full w-full flex-col overflow-hidden bg-ink-canvas">
      <SketchFilterDefs />
      <div className="hidden md:block">
        <Titlebar
          title={t(viewTitleKeys[view])}
          maximized={maximized}
          onToggleMaximize={() => void toggleMaximize()}
        />
      </div>
      <MobileHeader
        onOpenSettings={() => changeView("settings")}
        settingsActive={view === "settings"}
      />
      <div className="flex min-h-0 flex-1 overflow-hidden">
        <div className="hidden h-full md:flex">
          <Sidebar
            view={view}
            onChange={changeView}
            onHeaderDoubleClick={() => void toggleMaximize()}
          />
        </div>

        <main className="flex min-w-0 flex-1 flex-col pt-3 md:pt-4">
          <section className="min-h-0 flex-1 overflow-y-auto px-4 pb-4 pt-1 md:overflow-hidden md:px-6 md:pb-6 md:pt-2">
          {view === "send" && (
            <SendView
              session={sendSession}
              progress={sendProgress}
              diagnostics={sendSession ? (netDiagnostics[sendSession.transfer_id] ?? null) : null}
              prep={sendPrep}
              busy={busy === "send"}
              dragging={dragging}
              copied={copied}
              paused={sendPaused}
              lockOpen={sendLockOpen}
              password={sendPassword}
              error={error}
              onToggleLock={() => {
                setSendLockOpen((v) => {
                  if (v) setSendPassword("");
                  return !v;
                });
              }}
              onPasswordChange={setSendPassword}
              onPickFiles={() => void pickFiles()}
              onPickFolder={() => void pickFolderForSend()}
              onPause={() => void pauseSend()}
              onResume={() => void resumeSend()}
              onStop={() => void stopSend()}
              onCopy={() => void copyTicket()}
            />
          )}

          {view === "receive" && (
            <ReceiveView
              phase={recvPhase}
              ticket={ticket}
              password={recvPassword}
              preview={preview}
              progress={recvProgress}
              diagnostics={recvIdRef.current ? (netDiagnostics[recvIdRef.current] ?? null) : null}
              readyFiles={readyFiles}
              targetDir={targetDir}
              paused={paused}
              busy={busy === "preview" || busy === "receive"}
              error={error}
              onTicketChange={setTicket}
              onPasswordChange={setRecvPassword}
              onPaste={() => void pasteTicket()}
              onPreview={(ticketOverride) => void previewTicket(undefined, ticketOverride)}
              onUnlock={() => void unlockAndProceed()}
              onCancelPassword={resetReceive}
              onPickFolder={() => void pickTargetDir()}
              onSave={() => void beginReceive()}
              onCancelPreview={() => {
                setPreview(null);
                setRecvPhase("idle");
              }}
              onPause={() => void pauseReceive()}
              onResume={() => void resumeReceive()}
              onCancel={() => void cancelReceive()}
              onOpenFolder={() => void openPath(targetDir)}
              onOpenFile={(path) => void openPath(path)}
              onReset={resetReceive}
            />
          )}

          {view === "archive" && (
            <ArchiveView
              records={archive}
              busyId={archiveBusy}
              error={archiveError}
              query={archiveQuery}
              onQuery={setArchiveQuery}
              onOpen={(record) => void openArchiveRecord(record)}
              onResume={(record) => void resumeRecord(record)}
              onClear={() => void clearArchive()}
            />
          )}

          {view === "settings" && (
            <SettingsView
              targetDir={targetDir}
              autoOpenFolder={autoOpenFolder}
              singleUseTicket={singleUseTicket}
              lanOnly={lanOnly}
              zeroTrace={zeroTrace}
              customRelayUrl={customRelayUrl}
              archiveCount={archive.length}
              busy={busy === "settings"}
              saved={settingsSaved}
              error={error}
              onPickFolder={() => void pickAndSaveSettingsDir()}
              onChangeLanguage={(next) => void changeLanguage(next)}
              onToggleAutoOpen={(next) => void toggleAutoOpen(next)}
              onToggleSingleUse={(next) => void toggleSingleUse(next)}
              onToggleLanOnly={(next) => void toggleLanOnly(next)}
              onToggleZeroTrace={(next) => void toggleZeroTrace(next)}
              onSaveCustomRelay={(nextUrl) => void saveCustomRelay(nextUrl)}
              onClearArchive={() => void clearArchive()}
            />
          )}
          </section>
        </main>
      </div>
      <MobileBottomNav view={view} onChange={changeView} />
    </div>
  );
}
