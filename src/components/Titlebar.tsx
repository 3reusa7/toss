import { getCurrentWindow } from "@tauri-apps/api/window";
import { useI18n } from "../i18n";
import { IconClose, IconMaximize, IconMinimize, IconRestore } from "./icons/TossIcons";

interface Props {
  title: string;
  maximized: boolean;
  onToggleMaximize: () => void;
}

export function Titlebar({ title, maximized, onToggleMaximize }: Props) {
  const { dir, t } = useI18n();
  const win = getCurrentWindow();

  return (
    <header
      dir="ltr"
      className="relative flex h-[36px] w-full shrink-0 items-stretch justify-between border-b border-ink-line/60 bg-ink-outer select-none"
    >
      <div
        dir={dir}
        data-tauri-drag-region
        onDoubleClick={onToggleMaximize}
        className="flex min-w-0 flex-1 items-center px-5"
      >
        <h1 className="pointer-events-none truncate text-[14px] font-bold tracking-tight text-paper/90">
          {title}
        </h1>
      </div>

      <div
        dir="ltr"
        onMouseDown={(e) => e.stopPropagation()}
        onDoubleClick={(e) => e.stopPropagation()}
        className="flex shrink-0 items-stretch"
      >
        <button
          type="button"
          onClick={() => void win.minimize()}
          aria-label={t("window.minimize")}
          title={t("window.minimize")}
          className="flex h-[36px] w-[46px] items-center justify-center text-text-secondary transition-colors hover:bg-ink-line hover:text-text-primary"
        >
          <IconMinimize size={12} />
        </button>
        <button
          type="button"
          onClick={onToggleMaximize}
          aria-label={maximized ? t("window.restore") : t("window.maximize")}
          title={maximized ? t("window.restore") : t("window.maximize")}
          className="flex h-[36px] w-[46px] items-center justify-center text-text-secondary transition-colors hover:bg-ink-line hover:text-text-primary"
        >
          {maximized ? <IconRestore size={12} /> : <IconMaximize size={12} />}
        </button>
        <button
          type="button"
          onClick={() => void win.close()}
          aria-label={t("window.close")}
          title={t("window.close")}
          className="flex h-[36px] w-[46px] items-center justify-center text-text-secondary transition-colors hover:bg-danger hover:text-paper"
        >
          <IconClose size={12} />
        </button>
      </div>
    </header>
  );
}
