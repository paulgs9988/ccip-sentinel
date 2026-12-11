import { useToast } from "./Toast";
import { truncateMiddle } from "./format";

async function writeClipboard(text: string): Promise<boolean> {
  try {
    if (navigator.clipboard?.writeText) {
      await navigator.clipboard.writeText(text);
      return true;
    }
  } catch {
    // fall through to the legacy path
  }
  try {
    const area = document.createElement("textarea");
    area.value = text;
    area.setAttribute("readonly", "");
    area.style.position = "fixed";
    area.style.opacity = "0";
    document.body.appendChild(area);
    area.select();
    const ok = document.execCommand?.("copy") ?? false;
    area.remove();
    return ok;
  } catch {
    return false;
  }
}

/**
 * A hash or address shown truncated in the middle, with the full value in the
 * accessible name and a button that copies it.
 */
export function CopyableHash({
  value,
  label = "value",
  head = 6,
  tail = 4,
  full = false,
}: {
  value: string;
  /** What the value is, used in the copy button's name and the confirmation, e.g. "transaction hash". */
  label?: string;
  head?: number;
  tail?: number;
  /** Show the whole value instead of truncating. */
  full?: boolean;
}) {
  const toast = useToast();
  const shown = full ? value : truncateMiddle(value, head, tail);
  return (
    <span className="hash" data-hash={value}>
      <code className="hash__value" title={value}>
        <span aria-hidden={shown !== value ? "true" : undefined}>{shown}</span>
        {shown !== value ? <span className="visually-hidden">{value}</span> : null}
      </code>
      <button
        type="button"
        className="icon-button hash__copy"
        aria-label={`Copy ${label}`}
        title={`Copy ${label}`}
        onClick={async (e) => {
          e.stopPropagation();
          const ok = await writeClipboard(value);
          toast.show(ok ? `Copied ${label}` : `Could not copy ${label}`, ok ? "ok" : "crit");
        }}
      >
        <svg viewBox="0 0 16 16" width="12" height="12" aria-hidden="true" focusable="false">
          <rect x="5" y="5" width="8.5" height="8.5" rx="1.5" fill="none" stroke="currentColor" strokeWidth="1.4" />
          <path d="M3.5 10.5h-.5a1 1 0 0 1-1-1V3a1 1 0 0 1 1-1h6.5a1 1 0 0 1 1 1v.5" fill="none" stroke="currentColor" strokeWidth="1.4" />
        </svg>
      </button>
    </span>
  );
}
