import { useCallback, useEffect, useState } from "react";

export type ThemeChoice = "system" | "light" | "dark";
const STORAGE_KEY = "ccip-sentinel.theme";

function readStored(): ThemeChoice {
  try {
    const v = window.localStorage.getItem(STORAGE_KEY);
    return v === "light" || v === "dark" ? v : "system";
  } catch {
    return "system";
  }
}

export function applyTheme(choice: ThemeChoice): void {
  const root = document.documentElement;
  if (choice === "system") root.removeAttribute("data-theme");
  else root.setAttribute("data-theme", choice);
}

export function useTheme(): [ThemeChoice, (next: ThemeChoice) => void] {
  const [choice, setChoice] = useState<ThemeChoice>(readStored);
  useEffect(() => applyTheme(choice), [choice]);
  const update = useCallback((next: ThemeChoice) => {
    setChoice(next);
    try {
      if (next === "system") window.localStorage.removeItem(STORAGE_KEY);
      else window.localStorage.setItem(STORAGE_KEY, next);
    } catch {
      // Storage may be unavailable; the choice still applies for this visit.
    }
  }, []);
  return [choice, update];
}

const LABELS: Record<ThemeChoice, string> = { system: "System", light: "Light", dark: "Dark" };

export function ThemeSelect() {
  const [choice, setChoice] = useTheme();
  return (
    <label className="theme-select">
      <span className="visually-hidden">Colour theme</span>
      <select value={choice} onChange={(e) => setChoice(e.target.value as ThemeChoice)} aria-label="Colour theme">
        {(Object.keys(LABELS) as ThemeChoice[]).map((k) => (
          <option key={k} value={k}>
            {LABELS[k]} theme
          </option>
        ))}
      </select>
    </label>
  );
}
