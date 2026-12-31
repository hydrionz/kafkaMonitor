// 线性图标（stroke 风格，内联 SVG，无第三方依赖）
import type { CSSProperties } from "react";

export type IconName =
  | "plus" | "refresh" | "gear" | "chevron" | "folder" | "server" | "topic" | "partition" | "users"
  | "edit" | "trash" | "x" | "check" | "warning" | "info" | "search" | "save" | "send" | "play"
  | "stop" | "lock" | "home" | "file" | "help" | "list" | "keyboard" | "sun" | "moon" | "monitor" | "copy";

const ICONS: Record<IconName, string> = {
  plus: '<path d="M8 3v10M3 8h10"/>',
  refresh: '<path d="M13.5 8a5.5 5.5 0 1 1-1.6-3.9"/><path d="M13.5 2.5v2.8h-2.8"/>',
  gear: '<g transform="scale(0.6667)" stroke-width="2.25"><circle cx="12" cy="12" r="3"/><path d="M19.4 15a1.65 1.65 0 0 0 .33 1.82l.06.06a2 2 0 0 1 0 2.83 2 2 0 0 1-2.83 0l-.06-.06a1.65 1.65 0 0 0-1.82-.33 1.65 1.65 0 0 0-1 1.51V21a2 2 0 0 1-2 2 2 2 0 0 1-2-2v-.09A1.65 1.65 0 0 0 9 19.4a1.65 1.65 0 0 0-1.82.33l-.06.06a2 2 0 0 1-2.83 0 2 2 0 0 1 0-2.83l.06-.06a1.65 1.65 0 0 0 .33-1.82 1.65 1.65 0 0 0-1.51-1H3a2 2 0 0 1-2-2 2 2 0 0 1 2-2h.09A1.65 1.65 0 0 0 4.6 9a1.65 1.65 0 0 0-.33-1.82l-.06-.06a2 2 0 0 1 0-2.83 2 2 0 0 1 2.83 0l.06.06a1.65 1.65 0 0 0 1.82.33H9a1.65 1.65 0 0 0 1-1.51V3a2 2 0 0 1 2-2 2 2 0 0 1 2 2v.09a1.65 1.65 0 0 0 1 1.51 1.65 1.65 0 0 0 1.82-.33l.06-.06a2 2 0 0 1 2.83 0 2 2 0 0 1 0 2.83l-.06.06a1.65 1.65 0 0 0-.33 1.82V9a1.65 1.65 0 0 0 1.51 1H21a2 2 0 0 1 2 2 2 2 0 0 1-2 2h-.09a1.65 1.65 0 0 0-1.51 1z"/></g>',
  chevron: '<path d="M6 4l4 4-4 4"/>',
  folder: '<path d="M2 4.5h4l1.2 1.5H14v6.5H2z"/>',
  server: '<rect x="2" y="2.5" width="12" height="4.5" rx="1"/><rect x="2" y="9" width="12" height="4.5" rx="1"/><path d="M4.5 4.8h.01M4.5 11.3h.01"/>',
  topic: '<path d="M3 4h10M3 8h10M3 12h10"/><path d="M1.5 4h.01M1.5 8h.01M1.5 12h.01"/>',
  partition: '<circle cx="8" cy="8" r="5.5"/><path d="M8 2.5V8l4 2.5"/>',
  users: '<circle cx="6" cy="5.5" r="2.2"/><path d="M2 13c.4-2.2 2-3.5 4-3.5s3.6 1.3 4 3.5"/><path d="M10.5 3.6a2 2 0 0 1 0 3.8M11.5 9.6c1.3.3 2.3 1.3 2.7 3"/>',
  edit: '<path d="M3 13l1-3 7-7 2 2-7 7z"/><path d="M10 4l2 2"/>',
  trash: '<path d="M3 4.5h10M6 4.5V3h4v1.5M4.5 4.5l.6 8.5h5.8l.6-8.5"/>',
  x: '<path d="M4 4l8 8M12 4l-8 8"/>',
  check: '<path d="M3 8.5l3 3 7-7"/>',
  warning: '<path d="M8 2.2l6 11H2z"/><path d="M8 6v3.5M8 11.4h.01"/>',
  info: '<circle cx="8" cy="8" r="6"/><path d="M8 7.2v3.6M8 5h.01"/>',
  search: '<circle cx="7" cy="7" r="4.4"/><path d="M10.4 10.4L14 14"/>',
  save: '<path d="M8 2.5v7M5 6.8l3 3 3-3M3 13.5h10"/>',
  send: '<path d="M2 8l11.5-5.5L10.5 14l-2.4-4.6z"/><path d="M8.1 9.4L13.5 2.5"/>',
  play: '<path d="M5 3.2l7.5 4.8L5 12.8z"/>',
  stop: '<rect x="4" y="4" width="8" height="8" rx="1"/>',
  lock: '<rect x="3.5" y="7" width="9" height="6.5" rx="1"/><path d="M5.5 7V5.5a2.5 2.5 0 0 1 5 0V7"/>',
  home: '<path d="M2.5 7.5L8 2.5l5.5 5"/><path d="M4 7v6.5h8V7"/>',
  file: '<path d="M4 2h5l3 3v9H4z"/><path d="M9 2v3h3"/>',
  help: '<circle cx="8" cy="8" r="6"/><path d="M6.2 6.2a1.9 1.9 0 1 1 3.2 1.4c-.7.5-1.4 1-1.4 2M8 11.6h.01"/>',
  list: '<path d="M5 4h8M5 8h8M5 12h8M2 4h.01M2 8h.01M2 12h.01"/>',
  keyboard: '<rect x="1.5" y="3.5" width="13" height="9" rx="1.6"/><path d="M4.2 6.3h.01M6.5 6.3h.01M8.8 6.3h.01M11.1 6.3h.01M4.8 9.6h6.4"/>',
  sun: '<circle cx="8" cy="8" r="2.8"/><path d="M8 1.6v1.5M8 12.9v1.5M1.6 8h1.5M12.9 8h1.5M3.5 3.5l1.05 1.05M11.45 11.45l1.05 1.05M12.5 3.5l-1.05 1.05M4.55 11.45L3.5 12.5"/>',
  moon: '<path d="M13 9.4A5.5 5.5 0 0 1 6.6 3a5.5 5.5 0 1 0 6.4 6.4z"/>',
  monitor: '<rect x="1.5" y="2.5" width="13" height="8.5" rx="1.2"/><path d="M5.5 13.5h5M8 11v2.5"/>',
  copy: '<rect x="5.5" y="5.5" width="8" height="8" rx="1.2"/><path d="M10.5 5.5V4a1 1 0 0 0-1-1H4a1 1 0 0 0-1 1v5.5a1 1 0 0 0 1 1h1.5"/>',
};

export function Icon(props: { name: IconName; className?: string; size?: number; style?: CSSProperties }) {
  const size = props.size ?? 14;
  return (
    <svg
      className={"ico " + (props.className ?? "")}
      viewBox="0 0 16 16"
      width={size}
      height={size}
      fill="none"
      stroke="currentColor"
      strokeWidth="1.5"
      strokeLinecap="round"
      strokeLinejoin="round"
      aria-hidden="true"
      style={props.style}
      dangerouslySetInnerHTML={{ __html: ICONS[props.name] }}
    />
  );
}
