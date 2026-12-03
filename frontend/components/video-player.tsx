'use client';
import {
  useCallback,
  useEffect,
  useLayoutEffect,
  useMemo,
  useRef,
  useState,
  type ReactNode,
} from 'react';
import Link from 'next/link';
import Image from 'next/image';
import {
  ChevronDown,
  ChevronUp,
  Clock,
  Film,
  Maximize2,
  MessageSquare,
  RefreshCw,
  SlidersHorizontal,
} from 'lucide-react';
import { useAuth } from '@/components/auth-provider';
import { AuthDialog } from '@/components/auth-dialog';
import { ReportButton } from '@/components/report-button';
import { useWatchHistory } from '@/hooks/use-watch-history';
import { useVideoPlayBehavior } from '@/hooks/use-video-play-behavior';
import { watchTime } from '@/lib/watch-history';
import { request } from '@/lib/api';
import {
  videoCategories,
  videoDiscovery,
  type VideoCardData,
} from '@/lib/video-discovery';
import type { ApiEnvelope, Page, Video } from '@/lib/types';
import {
  danmakuRequestID,
  scheduleDanmakus,
  type VideoDanmaku,
} from '@/lib/video-danmaku';

function formatDanmakuTime(ms: number): string {
  const totalSec = Math.max(0, Math.floor(ms / 1000));
  const h = Math.floor(totalSec / 3600);
  const m = Math.floor((totalSec % 3600) / 60);
  const s = totalSec % 60;
  if (h > 0) {
    return `${h}:${String(m).padStart(2, '0')}:${String(s).padStart(2, '0')}`;
  }
  return `${String(m).padStart(2, '0')}:${String(s).padStart(2, '0')}`;
}

function mergeDanmakus(
  existing: VideoDanmaku[],
  incoming: VideoDanmaku[],
): VideoDanmaku[] {
  const byID = new Map<string, VideoDanmaku>();
  for (const item of existing) byID.set(item.danmaku_id, item);
  for (const item of incoming) byID.set(item.danmaku_id, item);
  return Array.from(byID.values()).sort(
    (a, b) =>
      a.position_ms - b.position_ms ||
      (BigInt(a.danmaku_id) < BigInt(b.danmaku_id) ? -1 : 1),
  );
}

async function fetchDanmakuSegment(
  apiBase: string,
  path: string,
  segIndex: number,
  signal: AbortSignal,
): Promise<{ items: VideoDanmaku[]; more: boolean }> {
  let cursor = '';
  const items: VideoDanmaku[] = [];
  let more = false;
  for (let i = 0; i < 10; i++) {
    const q = new URLSearchParams({
      from_ms: String(segIndex * 30000),
      to_ms: String((segIndex + 1) * 30000),
      limit: '100',
      cursor,
    });
    const { data } = await request<ApiEnvelope<Page<VideoDanmaku>>>(
      apiBase,
      `${path}?${q}`,
      { signal, cache: 'no-store' },
    );
    items.push(...data.items);
    more = data.has_more;
    if (!more) break;
    if (!data.next_cursor || cursor === data.next_cursor) {
      throw new Error('弹幕加载异常，请重试');
    }
    cursor = data.next_cursor;
  }
  return { items, more };
}

export function VideoPlayer({
  video,
  sidebarTop,
  belowPlayer,
}: {
  video: Video;
  sidebarTop?: ReactNode;
  belowPlayer?: ReactNode;
}) {
  const { apiBase, user } = useAuth();
  const media = useRef<HTMLVideoElement>(null);
  const frame = useRef<HTMLDivElement>(null);
  const history = useWatchHistory(media, video.video_id, video.duration_ms);
  useVideoPlayBehavior(media, video.video_id, video.duration_ms);

  const [time, setTime] = useState(0);
  const [enabled, setEnabled] = useState(true);
  const [lanes, setLanes] = useState(4);
  const [size, setSize] = useState(24);
  const [opacity, setOpacity] = useState(0.9);
  const [words, setWords] = useState('');
  const [users, setUsers] = useState<string[]>([]);
  const [text, setText] = useState('');
  const [color, setColor] = useState('#ffffff');
  const [settingsOpen, setSettingsOpen] = useState(false);
  const [listOpen, setListOpen] = useState(true);

  const [login, setLogin] = useState(false);
  const [busy, setBusy] = useState(false);
  const [error, setError] = useState('');
  const [loadError, setLoadError] = useState('');
  const [mediaError, setMediaError] = useState('');
  const [refresh, setRefresh] = useState(0);
  const [fullRefresh, setFullRefresh] = useState(0);
  const [historyLoading, setHistoryLoading] = useState(false);
  const [truncated, setTruncated] = useState(false);
  const [allDanmakus, setAllDanmakus] = useState<VideoDanmaku[]>([]);
  const [relatedVideos, setRelatedVideos] = useState<VideoCardData[]>([]);

  const pending = useRef(false);
  const retry = useRef<{
    content: string;
    color: string;
    position_ms: number;
    request_id: string;
  } | null>(null);

  const window = Math.floor(time / 30000);
  const path = `/api/v1/videos/${video.video_id}/danmakus`;
  const [boxSize, setBoxSize] = useState({ width: 0, height: 0 });
  const spanRefs = useRef<Map<string, HTMLSpanElement>>(new Map());
  const spanWidths = useRef<Map<string, number>>(new Map());
  const widthRef = useRef(0);
  const opacityRef = useRef(opacity);

  useEffect(() => {
    opacityRef.current = opacity;
  }, [opacity]);

  useEffect(() => {
    const node = frame.current;
    if (!node) return;
    const updateSize = () => {
      widthRef.current = node.clientWidth;
      setBoxSize({ width: node.clientWidth, height: node.clientHeight });
    };
    updateSize();
    const observer = new ResizeObserver(updateSize);
    observer.observe(node);
    return () => observer.disconnect();
  }, []);

  useEffect(() => {
    const syncTimeBucket = () => {
      if (media.current) {
        const nextMs = Math.floor(media.current.currentTime * 1000);
        setTime((prev) => (Math.abs(nextMs - prev) >= 150 ? nextMs : prev));
      }
    };
    const timer = setInterval(syncTimeBucket, 200);
    return () => clearInterval(timer);
  }, []);

  useEffect(() => {
    const timer = setInterval(() => setRefresh((v) => v + 1), 10000);
    return () => clearInterval(timer);
  }, []);

  // Priority fetch for the active playback window [window-1, window, window+1].
  useEffect(() => {
    const c = new AbortController();
    async function loadWindow() {
      const starts = [window - 1, window, window + 1].filter(
        (n) => n >= 0 && n * 30000 < Math.max(video.duration_ms, 30000),
      );
      const pages = await Promise.all(
        starts.map((n) => fetchDanmakuSegment(apiBase, path, n, c.signal)),
      );
      if (!c.signal.aborted) {
        const loaded = pages.flatMap((p) => p.items);
        setAllDanmakus((prev) => mergeDanmakus(prev, loaded));
        setTruncated(pages.some((p) => p.more));
        setLoadError('');
      }
    }
    void loadWindow().catch((err) => {
      if (!c.signal.aborted) {
        setLoadError(err instanceof Error ? err.message : '弹幕读取失败');
      }
    });
    return () => c.abort();
  }, [apiBase, path, window, refresh, video.duration_ms]);

  // Background fetch of all remaining 30s segments for the clickable historical danmaku list.
  useEffect(() => {
    const c = new AbortController();
    const totalWindows = Math.min(
      120,
      Math.max(1, Math.ceil(Math.max(video.duration_ms, 30000) / 30000)),
    );
    async function loadAllSegments() {
      setHistoryLoading(true);
      const accumulated: VideoDanmaku[] = [];
      for (let start = 0; start < totalWindows; start += 4) {
        if (c.signal.aborted) return;
        const batch: number[] = [];
        for (let idx = start; idx < Math.min(start + 4, totalWindows); idx++) {
          batch.push(idx);
        }
        const pages = await Promise.all(
          batch.map((n) => fetchDanmakuSegment(apiBase, path, n, c.signal)),
        );
        for (const p of pages) accumulated.push(...p.items);
      }
      if (!c.signal.aborted) {
        setAllDanmakus(mergeDanmakus([], accumulated));
        setLoadError('');
      }
    }
    void loadAllSegments()
      .catch((err) => {
        if (!c.signal.aborted) {
          setLoadError(err instanceof Error ? err.message : '历史弹幕加载失败');
        }
      })
      .finally(() => {
        if (!c.signal.aborted) setHistoryLoading(false);
      });
    return () => c.abort();
  }, [apiBase, path, video.duration_ms, fullRefresh]);

  // Load related recommendations for the right sidebar.
  useEffect(() => {
    const c = new AbortController();
    void videoDiscovery
      .page(apiBase, 'recommended', video.category || '', '', c.signal)
      .then(({ data }) => {
        if (!c.signal.aborted) {
          setRelatedVideos(
            data.items
              .filter((item) => item.video_id !== video.video_id)
              .slice(0, 8),
          );
        }
      })
      .catch(() => {});
    return () => c.abort();
  }, [apiBase, video.category, video.video_id]);

  const blockedWords = useMemo(
    () =>
      words
        .split(/[,，\n]/)
        .map((s) => s.trim())
        .filter(Boolean),
    [words],
  );

  const filteredList = useMemo(
    () =>
      allDanmakus.filter(
        (item) =>
          !users.includes(item.user_id) &&
          !blockedWords.some((w) => item.content.includes(w)),
      ),
    [allDanmakus, users, blockedWords],
  );

  const windowItems = useMemo(
    () =>
      allDanmakus.filter(
        (i) =>
          i.position_ms >= Math.max(0, (window - 1) * 30000) &&
          i.position_ms < (window + 2) * 30000,
      ),
    [allDanmakus, window],
  );

  const fitLanes = Math.max(
    1,
    Math.min(lanes, Math.floor((boxSize.height - 70) / (size + 8))),
  );

  const scheduled = useMemo(
    () =>
      enabled
        ? scheduleDanmakus(windowItems, fitLanes, blockedWords, users)
        : [],
    [enabled, windowItems, fitLanes, blockedWords, users],
  );

  const activeCandidates = useMemo(
    () =>
      scheduled.filter(
        ({ item }) =>
          time + 600 >= item.position_ms && time - 8400 <= item.position_ms,
      ),
    [scheduled, time],
  );

  const candidateMapRef = useRef<Map<string, VideoDanmaku>>(new Map());
  const syncDanmakus = useCallback(() => {
    const videoEl = media.current;
    const stageWidth = widthRef.current || frame.current?.clientWidth || 0;
    if (!videoEl || stageWidth <= 0) return;
    const nowMs = videoEl.currentTime * 1000;
    for (const [id, el] of spanRefs.current.entries()) {
      const item = candidateMapRef.current.get(id);
      if (!item) continue;
      const elapsed = nowMs - item.position_ms;
      if (elapsed < 0 || elapsed >= 8000) {
        el.style.opacity = '0';
        continue;
      }
      let w = spanWidths.current.get(id);
      if (!w) {
        w = el.offsetWidth || 160;
        spanWidths.current.set(id, w);
      }
      const progress = elapsed / 8000;
      const x = stageWidth - progress * (stageWidth + w);
      el.style.transform = `translate3d(${x.toFixed(2)}px, 0, 0)`;
      el.style.opacity = String(opacityRef.current);
    }
  }, []);

  useLayoutEffect(() => {
    const nextMap = new Map<string, VideoDanmaku>();
    for (const row of activeCandidates) {
      nextMap.set(row.item.danmaku_id, row.item);
    }
    candidateMapRef.current = nextMap;
    for (const id of spanWidths.current.keys()) {
      if (!nextMap.has(id)) spanWidths.current.delete(id);
    }
    syncDanmakus();
  }, [activeCandidates, boxSize.width, size, opacity, syncDanmakus]);

  useEffect(() => {
    const videoEl = media.current;
    if (!videoEl || !enabled) return;
    let rafId = 0;
    const tick = () => {
      syncDanmakus();
      if (!videoEl.paused && !videoEl.ended) {
        rafId = requestAnimationFrame(tick);
      } else {
        rafId = 0;
      }
    };
    const startLoop = () => {
      if (!rafId && !videoEl.paused && !videoEl.ended) {
        rafId = requestAnimationFrame(tick);
      }
    };
    const syncOnce = () => syncDanmakus();
    syncOnce();
    startLoop();
    videoEl.addEventListener('play', startLoop);
    videoEl.addEventListener('playing', startLoop);
    videoEl.addEventListener('pause', syncOnce);
    videoEl.addEventListener('seeking', syncOnce);
    videoEl.addEventListener('seeked', syncOnce);
    videoEl.addEventListener('loadedmetadata', syncOnce);
    return () => {
      if (rafId) cancelAnimationFrame(rafId);
      videoEl.removeEventListener('play', startLoop);
      videoEl.removeEventListener('playing', startLoop);
      videoEl.removeEventListener('pause', syncOnce);
      videoEl.removeEventListener('seeking', syncOnce);
      videoEl.removeEventListener('seeked', syncOnce);
      videoEl.removeEventListener('loadedmetadata', syncOnce);
    };
  }, [enabled, syncDanmakus]);

  function jumpToTime(positionMs: number) {
    const videoEl = media.current;
    if (!videoEl) return;
    const targetSec = Math.max(0, positionMs / 1000);
    videoEl.currentTime = targetSec;
    setTime(Math.floor(positionMs));
    syncDanmakus();
    if (videoEl.paused) {
      void videoEl.play().catch(() => {});
    }
  }

  async function send() {
    if (!user) {
      setLogin(true);
      return;
    }
    if (pending.current || !text.trim() || !media.current) return;
    if (
      !retry.current ||
      retry.current.content !== text.trim() ||
      retry.current.color !== color
    ) {
      retry.current = {
        content: text.trim(),
        color,
        position_ms: Math.floor(media.current.currentTime * 1000),
        request_id: danmakuRequestID(),
      };
    }
    pending.current = true;
    setBusy(true);
    setError('');
    try {
      const { data: item } = await request<ApiEnvelope<VideoDanmaku>>(
        apiBase,
        path,
        { method: 'POST', body: JSON.stringify(retry.current) },
      );
      setAllDanmakus((prev) => mergeDanmakus(prev, [item]));
      setText('');
      retry.current = null;
      setRefresh((v) => v + 1);
    } catch (err) {
      setError(
        err instanceof Error ? err.message : '发送失败，点击发送可重试原消息',
      );
    } finally {
      pending.current = false;
      setBusy(false);
    }
  }

  async function remove(id: string) {
    if (pending.current) return;
    pending.current = true;
    setBusy(true);
    try {
      await request(apiBase, `${path}/${id}`, { method: 'DELETE' });
      setAllDanmakus((prev) => prev.filter((i) => i.danmaku_id !== id));
      setRefresh((v) => v + 1);
      setError('');
    } catch (err) {
      setError(err instanceof Error ? err.message : '删除失败');
    } finally {
      pending.current = false;
      setBusy(false);
    }
  }

  const categoryLabel =
    videoCategories.find(([id]) => id === video.category)?.[1] || '视频';
  const publishDate = video.published_at || video.created_at;

  return (
    <div className="grid gap-6 lg:grid-cols-[minmax(0,1fr)_340px] xl:grid-cols-[minmax(0,1fr)_380px]">
      <section className="min-w-0" aria-label="视频与弹幕">
        <div className="mb-4">
          <h1 className="break-words text-xl font-bold tracking-tight sm:text-2xl">
            {video.title}
          </h1>
          <div className="mt-2 flex flex-wrap items-center gap-x-4 gap-y-1 text-xs text-white/45">
            <span className="rounded bg-white/[0.06] px-2 py-0.5 text-white/70">
              {categoryLabel}
            </span>
            {video.duration_ms > 0 && (
              <span className="inline-flex items-center gap-1 tabular-nums">
                <Clock className="size-3.5" />
                {watchTime(video.duration_ms)}
              </span>
            )}
            <span className="inline-flex items-center gap-1 tabular-nums">
              <MessageSquare className="size-3.5" />
              {allDanmakus.length} 弹幕
            </span>
            {publishDate && (
              <span>{new Date(publishDate).toLocaleString('zh-CN')}</span>
            )}
          </div>
        </div>

        {history.resume > 0 && (
          <div className="mb-3 flex flex-wrap items-center gap-3 rounded-xl border border-white/10 bg-white/5 px-4 py-3 text-sm">
            <span className="text-white/65">
              上次看到 {watchTime(history.resume)}
            </span>
            <button
              className="text-[#ff8a80] hover:text-white"
              onClick={history.continueWatching}
            >
              继续播放
            </button>
            <button
              className="ml-auto text-white/40 hover:text-white"
              onClick={history.dismiss}
            >
              忽略
            </button>
          </div>
        )}

        <div className="overflow-hidden rounded-xl border border-white/10 bg-[#0d1017] shadow-[0_24px_70px_rgb(0_0_0/40%)]">
          <div ref={frame} className="relative bg-black">
            <video
              ref={media}
              src={video.play_url}
              controls
              controlsList="nofullscreen"
              playsInline
              preload="metadata"
              className="aspect-video h-full w-full object-contain"
              onSeeking={() =>
                setTime(Math.floor((media.current?.currentTime || 0) * 1000))
              }
              onLoadedMetadata={() => setMediaError('')}
              onError={() => setMediaError('视频加载失败，请检查媒体地址和编码')}
            >
              <track
                kind="captions"
                src="data:text/vtt,WEBVTT"
                srcLang="zh"
                label="暂无字幕"
              />
            </video>
            <div
              className="pointer-events-none absolute inset-x-0 top-0 bottom-14 overflow-hidden"
              aria-hidden="true"
            >
              {activeCandidates.map(({ item, lane }) => (
                <span
                  key={item.danmaku_id}
                  ref={(el) => {
                    if (el) {
                      spanRefs.current.set(item.danmaku_id, el);
                    } else {
                      spanRefs.current.delete(item.danmaku_id);
                      spanWidths.current.delete(item.danmaku_id);
                    }
                  }}
                  className="video-danmaku-item absolute max-w-[65%] truncate whitespace-nowrap font-semibold"
                  style={{
                    top: `${8 + lane * (size + 8)}px`,
                    left: 0,
                    fontSize: size,
                    color: item.color,
                    textShadow: '1px 1px 2px #000,-1px -1px 2px #000',
                  }}
                >
                  {item.content}
                </span>
              ))}
            </div>
          </div>

          <div className="border-t border-white/8 bg-[#10131b] px-3 py-2.5 sm:px-4">
            <div className="flex flex-wrap items-center gap-3">
              <span className="hidden text-xs text-white/45 sm:inline tabular-nums">
                已装填 {filteredList.length} 条弹幕
              </span>
              <label className="inline-flex cursor-pointer items-center gap-1.5 text-xs text-white/75">
                <input
                  type="checkbox"
                  checked={enabled}
                  onChange={(e) => setEnabled(e.target.checked)}
                />
                弹幕
              </label>
              <button
                type="button"
                onClick={() => setSettingsOpen((v) => !v)}
                className={`inline-flex items-center gap-1 rounded px-2 py-1 text-xs transition ${settingsOpen ? 'bg-[#ff4d3d]/15 text-[#ff8a80]' : 'text-white/55 hover:bg-white/5 hover:text-white'}`}
              >
                <SlidersHorizontal className="size-3.5" />
                设置
              </button>
              <button
                type="button"
                aria-label="弹幕全屏"
                onClick={async () => {
                  try {
                    if (document.fullscreenElement) {
                      await document.exitFullscreen();
                    } else {
                      await frame.current?.requestFullscreen();
                    }
                  } catch {
                    setError('当前浏览器不支持弹幕全屏');
                  }
                }}
                className="inline-flex items-center gap-1 rounded px-2 py-1 text-xs text-white/55 transition hover:bg-white/5 hover:text-white"
              >
                <Maximize2 className="size-3.5" />
                全屏
              </button>

              <form
                className="flex min-w-[220px] flex-1 items-center gap-2"
                onSubmit={(e) => {
                  e.preventDefault();
                  void send();
                }}
              >
                <select
                  aria-label="弹幕颜色"
                  value={color}
                  onChange={(e) => setColor(e.target.value)}
                  className="h-9 rounded-lg border border-white/10 bg-[#090c12] px-2 text-xs text-white/80 outline-none"
                >
                  <option value="#ffffff">白色</option>
                  <option value="#ffe066">黄色</option>
                  <option value="#ff8a80">珊瑚色</option>
                </select>
                <input
                  aria-label="弹幕正文"
                  className="h-9 min-w-0 flex-1 rounded-lg border border-white/10 bg-[#090c12] px-3 text-xs text-white/90 outline-none placeholder:text-white/30 focus:border-[#ff4d3d]/60"
                  maxLength={100}
                  value={text}
                  disabled={busy}
                  placeholder="发个友善的弹幕见证当下"
                  onChange={(e) => setText(e.target.value)}
                />
                <button
                  className="creator-primary h-9 shrink-0 px-4 text-xs"
                  disabled={busy || !text.trim()}
                >
                  {busy ? '发送中…' : '发送'}
                </button>
              </form>
            </div>

            {settingsOpen && (
              <div className="mt-3 flex flex-wrap items-center gap-4 border-t border-white/6 pt-3 text-xs text-white/65">
                <label>
                  密度{' '}
                  <select
                    aria-label="弹幕密度"
                    className="rounded border border-white/10 bg-[#090c12] px-2 py-1"
                    value={lanes}
                    onChange={(e) => setLanes(Number(e.target.value))}
                  >
                    <option value={2}>少量</option>
                    <option value={4}>适中</option>
                    <option value={6}>较多</option>
                  </select>
                </label>
                <label>
                  字号{' '}
                  <select
                    aria-label="弹幕字号"
                    className="rounded border border-white/10 bg-[#090c12] px-2 py-1"
                    value={size}
                    onChange={(e) => setSize(Number(e.target.value))}
                  >
                    <option value={18}>小</option>
                    <option value={24}>中</option>
                    <option value={30}>大</option>
                  </select>
                </label>
                <label className="flex items-center gap-2">
                  透明度{' '}
                  <input
                    aria-label="弹幕透明度"
                    type="range"
                    min="0.3"
                    max="1"
                    step="0.1"
                    value={opacity}
                    onChange={(e) => setOpacity(Number(e.target.value))}
                  />
                </label>
                <label className="flex min-w-[200px] flex-1 items-center gap-2">
                  <span className="shrink-0">屏蔽词</span>
                  <input
                    className="h-8 min-w-0 flex-1 rounded border border-white/10 bg-[#090c12] px-2.5 text-xs text-white/85 outline-none"
                    placeholder="逗号分隔多个关键词"
                    value={words}
                    maxLength={500}
                    onChange={(e) => setWords(e.target.value)}
                  />
                </label>
                {users.length > 0 && (
                  <button
                    type="button"
                    className="text-[#ff8a80] underline"
                    onClick={() => setUsers([])}
                  >
                    取消屏蔽 ({users.length})
                  </button>
                )}
              </div>
            )}

            {error && (
              <p role="alert" className="mt-2 text-xs text-red-300">
                {error}
              </p>
            )}
            {loadError && (
              <p role="alert" className="mt-2 text-xs text-red-300">
                {loadError}
                <button
                  type="button"
                  className="ml-3 underline"
                  onClick={() => setFullRefresh((v) => v + 1)}
                >
                  重试
                </button>
              </p>
            )}
            {truncated && (
              <p className="mt-2 text-xs text-white/40">
                部分时段弹幕较多，已按窗口上限展示。
              </p>
            )}
          </div>
        </div>

        {history.status && (
          <output className="mt-3 flex flex-wrap items-center gap-3 text-xs text-amber-200/80">
            <span>{history.status}</span>
            <button className="underline" onClick={history.retry}>
              重新启用保存
            </button>
          </output>
        )}
        {mediaError && (
          <p role="alert" className="mt-3 text-red-300">
            {mediaError}
          </p>
        )}

        {belowPlayer}
      </section>

      <aside className="min-w-0 space-y-4">
        {sidebarTop}

        <section
          aria-label="历史弹幕列表"
          className="overflow-hidden rounded-xl border border-white/8 bg-[#0f1219]"
        >
          <div className="flex h-12 items-center justify-between border-b border-white/8 px-4">
            <div className="flex items-center gap-2">
              <h2 className="text-sm font-semibold">弹幕列表</h2>
              <span className="rounded bg-white/[0.06] px-1.5 py-0.5 text-[11px] tabular-nums text-white/55">
                {filteredList.length}
              </span>
            </div>
            <div className="flex items-center gap-1">
              <button
                type="button"
                aria-label="刷新弹幕列表"
                onClick={() => setFullRefresh((v) => v + 1)}
                className="rounded p-1.5 text-white/45 transition hover:bg-white/5 hover:text-white"
              >
                <RefreshCw
                  className={`size-3.5 ${historyLoading ? 'animate-spin' : ''}`}
                />
              </button>
              <button
                type="button"
                aria-expanded={listOpen}
                onClick={() => setListOpen((v) => !v)}
                className="inline-flex items-center gap-1 rounded px-2 py-1 text-xs text-white/55 transition hover:bg-white/5 hover:text-white"
              >
                {listOpen ? '收起' : '展开'}
                {listOpen ? (
                  <ChevronUp className="size-3.5" />
                ) : (
                  <ChevronDown className="size-3.5" />
                )}
              </button>
            </div>
          </div>

          {listOpen && (
            <>
              <div className="flex items-center gap-2 border-b border-white/6 bg-white/[0.02] px-4 py-2 text-[11px] text-white/40">
                <span className="w-14 shrink-0">时间</span>
                <span className="min-w-0 flex-1">弹幕内容</span>
                <span className="shrink-0">操作</span>
              </div>
              <div className="max-h-[420px] divide-y divide-white/[0.04] overflow-y-auto">
                {filteredList.length === 0 ? (
                  historyLoading ? (
                    <div className="h-32" />
                  ) : (
                    <p className="px-4 py-12 text-center text-xs text-white/35">
                      暂无弹幕
                    </p>
                  )
                ) : (
                  filteredList.map((item) => {
                    const isNearCurrent =
                      Math.abs(time - item.position_ms) < 2000;
                    return (
                      <div
                        key={item.danmaku_id}
                        className={`group flex items-center gap-2 px-4 py-2 text-xs transition hover:bg-white/[0.04] ${isNearCurrent ? 'bg-[#ff4d3d]/10' : ''}`}
                      >
                        <button
                          type="button"
                          onClick={() => jumpToTime(item.position_ms)}
                          title={`跳转到 ${formatDanmakuTime(item.position_ms)}`}
                          className="flex min-w-0 flex-1 items-center gap-2 text-left"
                        >
                          <span className="w-14 shrink-0 font-mono text-[11px] tabular-nums text-[#ff8a80]">
                            {formatDanmakuTime(item.position_ms)}
                          </span>
                          <span className="min-w-0 flex-1 truncate text-white/80 group-hover:text-white">
                            {item.content}
                          </span>
                        </button>
                        <div className="flex shrink-0 items-center gap-2 text-[11px] text-white/35 opacity-85 group-hover:opacity-100">
                          <button
                            type="button"
                            onClick={() =>
                              setUsers((v) =>
                                v.includes(item.user_id)
                                  ? v
                                  : [...v, item.user_id],
                              )
                            }
                            className="hover:text-white"
                          >
                            屏蔽
                          </button>
                          <ReportButton
                            kind="video_danmaku"
                            id={item.danmaku_id}
                          />
                          {String(user?.user_id) === item.user_id && (
                            <button
                              type="button"
                              disabled={busy}
                              onClick={() => void remove(item.danmaku_id)}
                              className="hover:text-red-300"
                            >
                              删除
                            </button>
                          )}
                        </div>
                      </div>
                    );
                  })
                )}
              </div>
            </>
          )}
        </section>

        {relatedVideos.length > 0 && (
          <section
            aria-label="相关推荐"
            className="rounded-xl border border-white/8 bg-[#0f1219] p-4"
          >
            <h2 className="mb-3 text-sm font-semibold">接下来播放</h2>
            <div className="space-y-3">
              {relatedVideos.map((item) => (
                <Link
                  key={item.video_id}
                  href={`/video/${item.video_id}`}
                  className="group flex gap-3 rounded-lg p-1 transition hover:bg-white/[0.04]"
                >
                  <div className="relative aspect-video w-32 shrink-0 overflow-hidden rounded-lg border border-white/8 bg-[#151923]">
                    {item.cover_url ? (
                      <Image
                        src={item.cover_url}
                        alt=""
                        fill
                        sizes="128px"
                        unoptimized
                        className="object-cover"
                      />
                    ) : (
                      <div className="grid size-full place-items-center text-white/20">
                        <Film className="size-5" />
                      </div>
                    )}
                    {item.duration_ms > 0 && (
                      <span className="absolute right-1 bottom-1 rounded bg-black/75 px-1.5 py-0.5 text-[10px] tabular-nums text-white/90">
                        {watchTime(item.duration_ms)}
                      </span>
                    )}
                  </div>
                  <div className="min-w-0 flex-1">
                    <p className="line-clamp-2 break-words text-xs font-medium leading-5 text-white/85 group-hover:text-[#ff8a80]">
                      {item.title}
                    </p>
                    <p className="mt-1 truncate text-[11px] text-white/40">
                      {item.owner_name || `作者 #${item.owner_id}`}
                    </p>
                  </div>
                </Link>
              ))}
            </div>
          </section>
        )}
      </aside>

      <AuthDialog open={login} onOpenChange={setLogin} />
    </div>
  );
}
