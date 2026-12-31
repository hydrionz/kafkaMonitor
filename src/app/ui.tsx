// 通用展示组件：Modal / EmptyState
import { useEffect, useRef } from "react";
import type { ReactNode } from "react";
import { Icon, type IconName } from "./icons";

export function Modal(props: {
  title: string;
  width?: number;
  onClose: () => void;
  footer?: ReactNode;
  bodyClassName?: string;
  children: ReactNode;
}) {
  const { title, width = 560, onClose, footer, bodyClassName, children } = props;
  const ref = useRef<HTMLDivElement>(null);
  const closeRef = useRef(onClose);
  closeRef.current = onClose;

  useEffect(() => {
    const onKey = (e: KeyboardEvent) => {
      if (e.key === "Escape") {
        e.stopPropagation();
        closeRef.current();
      }
    };
    window.addEventListener("keydown", onKey);
    return () => window.removeEventListener("keydown", onKey);
  }, []);

  useEffect(() => {
    const el = ref.current?.querySelector<HTMLElement>(
      ".dialog-body input:not([disabled]):not([type=checkbox]):not([type=radio]), .dialog-body textarea:not([disabled]), .dialog-body select:not([disabled]), .dialog-body button:not([disabled])",
    );
    try {
      el?.focus();
    } catch {
      /* ignore */
    }
  }, []);

  return (
    <div
      className="overlay"
      onMouseDown={(e) => {
        if (e.target === e.currentTarget) onClose();
      }}
    >
      <div className="dialog" role="dialog" aria-modal="true" aria-label={title} style={{ width }} ref={ref}>
        <div className="dialog-head">
          <h2>{title}</h2>
          <button type="button" className="btn icon ghost" aria-label="关闭" onClick={onClose}>
            <Icon name="x" />
          </button>
        </div>
        <div className={"dialog-body" + (bodyClassName ? " " + bodyClassName : "")}>{children}</div>
        {footer != null && <div className="dialog-foot">{footer}</div>}
      </div>
    </div>
  );
}

export function EmptyState(props: { icon: IconName; title: string; desc?: ReactNode; spin?: boolean; children?: ReactNode }) {
  return (
    <div className="empty-state">
      <div className="empty-ico">
        <Icon name={props.icon} className={props.spin ? "spin" : undefined} />
      </div>
      <div className="empty-title">{props.title}</div>
      {props.desc != null && <div className="empty-desc">{props.desc}</div>}
      {props.children}
    </div>
  );
}

export function LoadingBlock({ text }: { text: string }) {
  return (
    <div className="loading-block">
      <Icon name="refresh" className="spin" /> {text}
    </div>
  );
}

export function SkeletonTable({ cols, rows = 6 }: { cols: number; rows?: number }) {
  const widths = ["w60", "w40", "w80"];
  return (
    <table className="table">
      <tbody>
        {Array.from({ length: rows }).map((_, r) => (
          <tr key={r} className="skel-row">
            {Array.from({ length: cols }).map((__, c) => (
              <td key={c}>
                <span className={"skel " + widths[c % widths.length]} />
              </td>
            ))}
          </tr>
        ))}
      </tbody>
    </table>
  );
}
