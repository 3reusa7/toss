export type View = "send" | "receive" | "archive" | "settings";

export interface FileMeta {
  name: string;
  relative_path: string;
  size: number;
  fingerprint: string;
}

export interface SendSession {
  transfer_id: string;
  ticket: string;
  display_name: string;
  extra_count?: number;
  is_folder: boolean;
  total_files: number;
  total_bytes: number;
  items: FileMeta[];
  locked: boolean;
  lan_only: boolean;
}

export interface CollectionPreview {
  ticket: string;
  display_name: string;
  extra_count?: number;
  is_folder: boolean;
  total_files: number;
  total_bytes: number;
  items: FileMeta[];
  locked: boolean;
  unlocked: boolean;
}

export interface SendPrepEvent {
  display_name: string;
  extra_count?: number;
  is_folder: boolean;
  total_files: number;
  total_bytes: number;
  index: number;
  name: string;
  bytes_done: number;
  speed_bps: number;
  files_per_sec: number;
}

export type ConnectionMode = "LOCAL" | "DIRECT" | "RELAY" | "RECONNECTING";

export interface ProgressEvent {
  transfer_id: string;
  current_file: string;
  file_index: number;
  total_files: number;
  file_percent: number;
  bytes_done: number;
  total_bytes: number;
  speed_bps: number;
  is_relay: boolean;
  connection_mode?: ConnectionMode;
  state: "ACTIVE" | "RECONNECTING" | "PAUSED";
}

export interface FileReadyEvent {
  transfer_id: string;
  file_name: string;
  relative_path: string;
  full_path: string;
  index: number;
}

export interface TransferDoneEvent {
  transfer_id: string;
  status: string;
  target_dir: string | null;
}

export interface TransferErrorEvent {
  transfer_id: string;
  code: string;
  params?: Record<string, string>;
}

export interface ArchiveRecord {
  id: string;
  direction: "SEND" | "RECEIVE";
  status: "COMPLETED" | "IN_PROGRESS" | "PAUSED" | "FAILED" | "CANCELED";
  ticket: string;
  display_name: string;
  extra_count?: number;
  is_folder: boolean;
  source_path: string | null;
  created_at: number;
  total_files: number;
  completed_files: number;
  total_bytes: number;
  bytes_transferred: number;
  target_dir: string | null;
  locked: boolean;
  files: string[];
}

export interface AppSettings {
  download_dir: string;
  auto_open_folder: boolean;
  single_use_ticket: boolean;
  lan_only: boolean;
  zero_trace: boolean;
  language: string;
  custom_relay_url: string;
}

export interface ReadyFile {
  file_name: string;
  relative_path: string;
  full_path: string;
  index: number;
}
