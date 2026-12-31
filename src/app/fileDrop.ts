// 原生文件拖拽：Tauri drag-drop 事件（物理像素坐标）→ 命中 [data-file-drop] 控件 → 把绝对路径回填给注册的回调。
import { useEffect, useRef } from "react";
import type { UnlistenFn } from "@tauri-apps/api/event";
import { onDragDrop, onDragEnter, onDragLeave, onDragOver } from "../ipc/client";
import { isTauriRuntime } from "./nativeDialogs";

const handlers = new Map<string, (path: string) => void>();
let overEl: HTMLElement | null = null;

export function useFileDrop(id: string, onPath: (path: string) => void): void {
  const ref = useRef(onPath);
  ref.current = onPath;
  useEffect(() => {
    const h = (p: string) => ref.current(p);
    handlers.set(id, h);
    return () => {
      if (handlers.get(id) === h) handlers.delete(id);
    };
  }, [id]);
}

function dropTarget(el: Element | null): HTMLElement | null {
  return el ? (el.closest("[data-file-drop]") as HTMLElement | null) : null;
}

function targetAt(pos: { x: number; y: number }): HTMLElement | null {
  const dpr = window.devicePixelRatio || 1;
  return dropTarget(document.elementFromPoint(pos.x / dpr, pos.y / dpr));
}

export function useNativeFileDrop(): void {
  useEffect(() => {
    if (!isTauriRuntime()) return;
    let dead = false;
    const uns: UnlistenFn[] = [];
    const keep = (p: Promise<UnlistenFn>) => {
      void p
        .then((u) => {
          if (dead) u();
          else uns.push(u);
        })
        .catch(() => undefined);
    };
    const setOver = (el: HTMLElement | null) => {
      if (overEl && overEl !== el) overEl.classList.remove("file-drop-over");
      overEl = el;
      if (el) el.classList.add("file-drop-over");
    };
    keep(onDragEnter((p) => setOver(targetAt(p.position))));
    keep(onDragOver((p) => setOver(targetAt(p.position))));
    keep(onDragLeave(() => setOver(null)));
    keep(
      onDragDrop((p) => {
        setOver(null);
        const id = targetAt(p.position)?.dataset.fileDrop;
        const h = id ? handlers.get(id) : undefined;
        const path = p.paths[0];
        if (h && path) h(path);
      }),
    );
    return () => {
      dead = true;
      uns.forEach((u) => u());
      if (overEl) overEl.classList.remove("file-drop-over");
      overEl = null;
    };
  }, []);
}
