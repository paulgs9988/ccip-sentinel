import { useId, type ReactNode } from "react";

/**
 * Shows `content` while the trigger is hovered or focused. The trigger is
 * focusable so keyboard users get the same explanation as mouse users.
 */
export function Tooltip({
  content,
  children,
  className,
  placement = "top",
}: {
  content: ReactNode;
  children: ReactNode;
  className?: string;
  placement?: "top" | "bottom";
}) {
  const id = useId();
  return (
    <span className={`tip tip--${placement}${className ? ` ${className}` : ""}`}>
      <span className="tip__trigger" tabIndex={0} aria-describedby={id}>
        {children}
      </span>
      <span role="tooltip" id={id} className="tip__body">
        {content}
      </span>
    </span>
  );
}
