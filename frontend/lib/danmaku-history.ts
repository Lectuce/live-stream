import type { DanmakuMessage } from './types';

export const HISTORY_MAX_ITEMS = 300;
export const OVERLAY_TTL_MS = 13 * 1000;
export const OVERLAY_MAX_ITEMS = 24;

function historyKey(item: DanmakuMessage): string {
  return item.message_id || `${item.room_seq || 0}-${item.id || 0}`;
}

function historyOrderValue(item: DanmakuMessage): number {
  if (typeof item.room_seq === 'number' && item.room_seq > 0) return item.room_seq;
  if (typeof item.id === 'number' && item.id > 0) return item.id;
  if (item.created_at) {
    const parsed = Date.parse(item.created_at);
    if (Number.isFinite(parsed)) return parsed;
  }
  return 0;
}

/**
 * Keeps a bounded chronological window of danmaku history. Old entries are
 * evicted only when incoming danmaku push total count beyond maxItems.
 */
export function trimDanmakuWindow(
  items: DanmakuMessage[],
  maxItems = HISTORY_MAX_ITEMS,
): DanmakuMessage[] {
  const deduped = new Map<string, DanmakuMessage>();
  for (const item of items) {
    deduped.set(historyKey(item), item);
  }
  const ordered = Array.from(deduped.values()).sort((a, b) => historyOrderValue(a) - historyOrderValue(b));
  if (maxItems > 0 && ordered.length > maxItems) {
    return ordered.slice(-maxItems);
  }
  return ordered;
}

export function mergeDanmakuWindow(
  existing: DanmakuMessage[],
  incoming: DanmakuMessage[],
  maxItems = HISTORY_MAX_ITEMS,
): DanmakuMessage[] {
  return trimDanmakuWindow([...existing, ...incoming], maxItems);
}
