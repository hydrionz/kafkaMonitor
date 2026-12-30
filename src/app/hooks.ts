// 共享 hooks
import { useEffect, useRef } from "react";
import { appStore } from "./store";

/** 当所属标签页处于激活态且全局「刷新」被触发（工具栏 / F5）时调用 cb。 */
export function useRefresh(active: boolean, cb: () => void): void {
  const tick = appStore.state.refreshTick;
  const seen = useRef<number | null>(null);
  const cbRef = useRef(cb);
  cbRef.current = cb;
  useEffect(() => {
    if (!active) {
      seen.current = null;
      return;
    }
    if (seen.current === null) {
      seen.current = tick;
      return;
    }
    if (seen.current !== tick) {
      seen.current = tick;
      cbRef.current();
    }
  }, [active, tick]);
}

export type ViewProps = { tab: import("./store").Tab; active: boolean };

export function sleep(ms: number): Promise<void> {
  return new Promise((r) => setTimeout(r, ms));
}
