import { useNow } from "./clock";
import { formatAbsolute, formatRelative } from "./format";
import { Tooltip } from "./Tooltip";

/** "3m ago", with the absolute UTC time on hover and focus. Time comes from the injected clock. */
export function RelativeTime({ iso, focusable = false }: { iso: string | undefined | null; focusable?: boolean }) {
  const now = useNow();
  if (!iso) return <span className="muted">–</span>;
  const abs = formatAbsolute(iso);
  const time = (
    <time dateTime={iso} title={abs} className="reltime">
      {formatRelative(iso, now)}
    </time>
  );
  return focusable ? <Tooltip content={abs}>{time}</Tooltip> : time;
}
