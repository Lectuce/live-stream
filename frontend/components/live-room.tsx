'use client';

import { useCallback, useEffect, useRef, useState } from 'react';
import { ArrowLeft, CircleStop, Clock3, Heart, History, LoaderCircle, MessageCircle, Radio, RefreshCw, Send, Signal, SignalLow, Users } from 'lucide-react';
import Link from 'next/link';
import { AppHeader } from '@/components/app-header';
import { AuthDialog } from '@/components/auth-dialog';
import { Avatar, AvatarFallback } from '@/components/ui/avatar';
import { Badge } from '@/components/ui/badge';
import { Button } from '@/components/ui/button';
import { Input } from '@/components/ui/input';
import { Skeleton } from '@/components/ui/skeleton';
import { useAuth } from '@/components/auth-provider';
import { useLiveRoom } from '@/hooks/use-live-room';
import { ReportButton } from '@/components/report-button';
import { LivePlayer } from '@/components/live-player';
import { FollowButton } from '@/components/follow-button';
import { api } from '@/lib/api';
import {
  HISTORY_MAX_ITEMS,
  OVERLAY_MAX_ITEMS,
  OVERLAY_TTL_MS,
  mergeDanmakuWindow,
  trimDanmakuWindow,
} from '@/lib/danmaku-history';
import type { DanmakuMessage, Room } from '@/lib/types';

const stateLabels = { connecting: '正在加入', open: '互动中', recovering: '正在同步消息', closed: '已离开', error: '互动暂时中断' } as const;

type OverlayItem = {
  message: DanmakuMessage;
  expiresAt: number;
};

export function LiveRoom({ roomId }: { roomId: number }) {
  const { apiBase, user } = useAuth();
  const [room, setRoom] = useState<Room | null>(null);
  const [loading, setLoading] = useState(true);
  const [pageError, setPageError] = useState('');
  const [content, setContent] = useState('');
  const [authOpen, setAuthOpen] = useState(false);
  const [sidebarTab, setSidebarTab] = useState<'live' | 'history'>('live');
  const [historyMessages, setHistoryMessages] = useState<DanmakuMessage[]>([]);
  const [historyLoading, setHistoryLoading] = useState(false);
  const [historyError, setHistoryError] = useState('');
  const [hasMoreHistory, setHasMoreHistory] = useState(true);
  const [historyLoadedOnce, setHistoryLoadedOnce] = useState(false);
  const [overlayItems, setOverlayItems] = useState<OverlayItem[]>([]);
  const [stopping, setStopping] = useState(false);
  const chatEndRef = useRef<HTMLDivElement>(null);
  const historyEndRef = useRef<HTMLDivElement>(null);
  const oldestHistoryIDRef = useRef(0);
  const seenOverlayIDsRef = useRef<Set<string>>(new Set());
  const { messages, connection, onlineCount, likeCount, deliveryMode, roomStatus, error, send, likeSendState } = useLiveRoom(apiBase, roomId, room?.status === 1, room?.like_count || 0);

  const loadRoom = useCallback(async () => {
    setLoading(true);
    setPageError('');
    try {
      const result = await api.roomDetail(apiBase, roomId);
      setRoom({ ...result.data, room_id: result.data.room_id || roomId });
    } catch (err) {
      setPageError(err instanceof Error ? err.message : '房间读取失败');
    } finally {
      setLoading(false);
    }
  }, [apiBase, roomId]);

  // Loads bounded room history strictly into the right-side history tab without
  // injecting pre-join danmaku into the live fly overlay.
  const loadHistory = useCallback(async (older = false) => {
    setHistoryLoading(true);
    setHistoryError('');
    try {
      const oldest = older ? oldestHistoryIDRef.current : 0;
      const result = (await api.history(apiBase, roomId, oldest, 50)).data;
      const items = result.items || [];
      const pageOldest = items.reduce((min, item) => (item.id ? Math.min(min, item.id) : min), Number.MAX_SAFE_INTEGER);
      if (pageOldest !== Number.MAX_SAFE_INTEGER) {
        oldestHistoryIDRef.current = older && oldestHistoryIDRef.current > 0 ? Math.min(oldestHistoryIDRef.current, pageOldest) : pageOldest;
      }
      setHasMoreHistory(Boolean(result.has_more) && items.length > 0);
      setHistoryMessages((prev) =>
        older ? mergeDanmakuWindow(prev, items, HISTORY_MAX_ITEMS) : trimDanmakuWindow(items, HISTORY_MAX_ITEMS),
      );
      setHistoryLoadedOnce(true);
      if (!older) {
        setTimeout(() => historyEndRef.current?.scrollIntoView({ behavior: 'auto' }), 0);
      }
    } catch (err) {
      setHistoryError(err instanceof Error ? err.message : '历史弹幕读取失败');
    } finally {
      setHistoryLoading(false);
    }
  }, [apiBase, roomId]);

  useEffect(() => { queueMicrotask(() => void loadRoom()); }, [loadRoom]);
  useEffect(() => {
    const controller = new AbortController();
    const timer = setInterval(() => {
      void api.roomDetail(apiBase, roomId, controller.signal).then(({ data }) => {
        if (!controller.signal.aborted) setRoom(data);
      }).catch(() => {});
    }, 5000);
    return () => { clearInterval(timer); controller.abort(); };
  }, [apiBase, roomId]);

  // Play only live danmaku received after joining and auto-evict flown overlay items.
  useEffect(() => {
    if (!messages.length) return;
    const now = Date.now();
    const fresh: OverlayItem[] = [];
    for (const msg of messages) {
      const key = msg.message_id || `${msg.room_seq || 0}-${msg.id || 0}`;
      if (seenOverlayIDsRef.current.has(key)) continue;
      seenOverlayIDsRef.current.add(key);
      fresh.push({ message: msg, expiresAt: now + OVERLAY_TTL_MS });
    }
    if (seenOverlayIDsRef.current.size > 1500) {
      seenOverlayIDsRef.current = new Set(messages.map((m) => m.message_id || `${m.room_seq || 0}-${m.id || 0}`));
    }
    if (fresh.length) {
      queueMicrotask(() => {
        setOverlayItems((prev) => [...prev.filter((entry) => entry.expiresAt > now), ...fresh].slice(-OVERLAY_MAX_ITEMS));
        if (historyLoadedOnce) {
          const added = fresh.map((entry) => entry.message);
          setHistoryMessages((prev) => mergeDanmakuWindow(prev, added, HISTORY_MAX_ITEMS));
        }
      });
    }
  }, [historyLoadedOnce, messages]);

  useEffect(() => {
    if (!overlayItems.length) return;
    const timer = setInterval(() => {
      const now = Date.now();
      setOverlayItems((prev) => {
        const next = prev.filter((entry) => entry.expiresAt > now);
        return next.length === prev.length ? prev : next;
      });
    }, 1000);
    return () => clearInterval(timer);
  }, [overlayItems.length]);

  useEffect(() => {
    if (sidebarTab === 'live') {
      chatEndRef.current?.scrollIntoView({ behavior: 'smooth' });
    }
  }, [messages.length, sidebarTab]);

  useEffect(() => {
    if (sidebarTab === 'history' && !historyLoadedOnce && !historyLoading) {
      queueMicrotask(() => void loadHistory(false));
    }
  }, [historyLoadedOnce, historyLoading, loadHistory, sidebarTab]);

  useEffect(() => {
    if (roomStatus === null) return;
    queueMicrotask(() => {
      setRoom((current) => (current ? { ...current, status: roomStatus } : current));
    });
  }, [roomStatus]);

  function submit(event: React.SyntheticEvent<HTMLFormElement>) {
    event.preventDefault();
    if (!user) { setAuthOpen(true); return; }
    const text = content.trim();
    if (!text) return;
    if (send('danma', text)) {
      setContent('');
      setSidebarTab('live');
    }
  }

  function like() {
    if (!user) {
      setAuthOpen(true);
      return;
    }
    send('like');
  }

  async function stopRoom() {
    setStopping(true);
    try { await api.stopRoom(apiBase, roomId); await loadRoom(); }
    catch (err) { setPageError(err instanceof Error ? err.message : '关播失败'); }
    finally { setStopping(false); }
  }

  if (loading) return <><AppHeader /><main className="mx-auto max-w-[1480px] p-4 sm:p-6 lg:p-8"><Skeleton className="aspect-video w-full rounded-xl bg-white/5" /></main></>;
  if (pageError && !room) return <><AppHeader /><main className="grid min-h-[70vh] place-items-center p-6 text-center"><div><Radio className="mx-auto mb-4 size-10 text-white/20" /><h1 className="text-xl font-bold">无法打开直播间</h1><p className="mt-2 text-sm text-red-300">{pageError}</p><Link href="/live"><Button variant="outline" className="mt-5"><ArrowLeft />返回首页</Button></Link></div></main></>;
  if (!room) return null;

  const isOwner = user?.user_id === room.owner_id;
  return (
    <div className="min-h-screen bg-[#080a0f]">
      <AppHeader />
      <main className="mx-auto max-w-[1540px] px-3 pb-10 pt-4 sm:px-6 lg:px-8">
        <div className="mb-4 flex items-center justify-between gap-3"><Link href="/live" className="flex items-center gap-2 text-sm text-white/45 transition hover:text-white"><ArrowLeft className="size-4" />全部直播</Link><div className="flex items-center gap-2"><Badge variant="outline" className="border-white/10 bg-white/4 text-white/55">房间 #{roomId}</Badge>{isOwner && room.status === 1 && <Button variant="destructive" size="sm" onClick={() => void stopRoom()} disabled={stopping}>{stopping ? <LoaderCircle className="animate-spin" /> : <CircleStop />}结束直播</Button>}</div></div>
        <div className="grid gap-4 xl:grid-cols-[minmax(0,1fr)_380px]">
          <section className="min-w-0">
            <div className="relative aspect-video overflow-hidden rounded-xl border border-white/9 bg-black shadow-[0_30px_80px_rgb(0_0_0/35%)]">
              {room.status === 1 ? <>{room.play_url && !room.play_url.includes('live.example.com') ? <LivePlayer key={room.play_url} src={room.play_url} /> : <div className="absolute inset-0 grid place-items-center bg-[#090b10]"><div className="text-center"><div className="mx-auto grid size-20 place-items-center rounded-full border border-white/8 bg-white/[.025]"><Radio className="size-8 text-[#ff6255]" /></div><p className="mt-5 font-semibold">主播暂未开启画面</p><p className="mt-2 text-xs text-white/30">可以先在弹幕区和大家聊聊</p></div></div>}<div className="pointer-events-none absolute inset-0 overflow-hidden" aria-label="弹幕层">{overlayItems.map(({ message }, index) => <div key={message.message_id || `${message.room_seq}-${message.id}`} className="danmaku-fly absolute right-0 max-w-[70%] whitespace-nowrap rounded-full bg-black/45 px-3 py-1.5 text-sm font-medium text-white shadow backdrop-blur-sm" style={{ top: `${8 + (index % 7) * 11}%`, animationDuration: `${8 + (index % 5)}s` }}>{message.content}</div>)}</div></> : <div className="absolute inset-0 grid place-items-center"><div className="text-center"><CircleStop className="mx-auto size-10 text-white/20" /><h2 className="mt-4 text-xl font-bold">直播已经结束</h2><p className="mt-2 text-sm text-white/35">近期弹幕可在右侧「弹幕历史」拖动查看</p></div></div>}
              <div className="absolute left-3 top-3 flex items-center gap-2"><span className={`flex items-center gap-1.5 rounded-md px-2 py-1 text-[10px] font-bold ${room.status === 1 ? 'bg-[#ff4d3d]' : 'bg-white/10'}`}><span className={`size-1.5 rounded-full bg-white ${room.status === 1 ? 'live-dot' : ''}`} />{room.status === 1 ? '直播中' : '已结束'}</span>{room.status === 1 && <span className="rounded-md bg-black/50 px-2 py-1 text-[10px] text-white/75 backdrop-blur">实时弹幕</span>}</div>
            </div>
            <div className="mt-4 flex flex-col gap-4 rounded-xl border border-white/8 bg-[#0e1117] p-5 sm:flex-row sm:items-center sm:justify-between">
              <div className="flex min-w-0 items-center gap-3"><Avatar size="lg"><AvatarFallback className="bg-[#ff4d3d]/10 text-[#ff6b5e]">{(room.owner_username || 'L').slice(0, 1)}</AvatarFallback></Avatar><div className="min-w-0"><h1 className="truncate text-xl font-bold tracking-tight sm:text-2xl">{room.room_title}</h1><p className="mt-1 text-sm text-white/38">{room.owner_username || `主播 #${room.owner_id}`}{room.start_at && ` · ${new Date(room.start_at).toLocaleString('zh-CN')}`}</p></div></div>
              <div className="flex flex-wrap items-center gap-2">{!isOwner && <FollowButton userId={String(room.owner_id)} />}<div className="flex items-center gap-4 pr-2 text-sm text-white/45"><span className="flex items-center gap-1.5"><Users className="size-4" />{onlineCount}</span><span className="flex items-center gap-1.5"><Heart className={likeSendState === 'accepted' ? 'size-4 fill-[#ff6255] text-[#ff6255]' : 'size-4'} />{likeCount}</span></div><Button type="button" variant="outline" disabled={room.status !== 1 || connection !== 'open'} onClick={like} className="min-w-24 border-white/10 bg-white/4 hover:border-[#ff4d3d]/30 hover:text-[#ff6b5e]"><Heart className={likeSendState === 'accepted' ? 'fill-[#ff6255] text-[#ff6255]' : ''} />{likeSendState === 'accepted' ? '已点赞' : likeSendState === 'error' ? '重试' : '点赞'}</Button></div>
            </div>
            {(pageError || error) && <div className="mt-4 rounded-lg border border-red-400/15 bg-red-400/5 px-4 py-3 text-sm text-red-300">{pageError || error}</div>}
          </section>

          <aside className="flex min-h-[560px] flex-col overflow-hidden rounded-xl border border-white/8 bg-[#0e1117] xl:h-[calc(100vh-112px)] xl:max-h-[850px]">
            <div className="flex h-14 shrink-0 items-center justify-between gap-2 border-b border-white/8 px-3">
              <div className="flex items-center gap-1 rounded-lg bg-white/[.04] p-1">
                <button
                  type="button"
                  onClick={() => setSidebarTab('live')}
                  className={`rounded-md px-3 py-1 text-xs font-medium transition ${sidebarTab === 'live' ? 'bg-[#ff4d3d] text-white' : 'text-white/55 hover:text-white'}`}
                >
                  实时弹幕 ({messages.length})
                </button>
                <button
                  type="button"
                  onClick={() => setSidebarTab('history')}
                  className={`inline-flex items-center gap-1.5 rounded-md px-3 py-1 text-xs font-medium transition ${sidebarTab === 'history' ? 'bg-[#ff4d3d] text-white' : 'text-white/55 hover:text-white'}`}
                >
                  <History className="size-3.5" />弹幕历史
                </button>
              </div>
              <div className="flex items-center gap-1.5 text-[10px] text-white/35">
                {sidebarTab === 'live' ? (
                  <>
                    {connection === 'open' ? <Signal className="size-3 text-emerald-400" /> : <SignalLow className="size-3 text-amber-400" />}
                    <span>{stateLabels[connection]}</span>
                  </>
                ) : (
                  <Button
                    type="button"
                    variant="ghost"
                    size="icon-sm"
                    disabled={historyLoading}
                    onClick={() => { oldestHistoryIDRef.current = 0; void loadHistory(false); }}
                    aria-label="刷新弹幕历史"
                  >
                    <RefreshCw className={`size-3.5 ${historyLoading ? 'animate-spin' : ''}`} />
                  </Button>
                )}
              </div>
            </div>

            {sidebarTab === 'live' ? (
              <div className="min-h-0 flex-1 overflow-y-auto px-4 py-3">
                {messages.length ? (
                  <div className="space-y-1">
                    {messages.map((message) => <ChatMessage key={message.message_id || `${message.room_seq}-${message.id}`} message={message} />)}
                    <div ref={chatEndRef} />
                  </div>
                ) : (
                  <div className="grid h-full min-h-72 place-items-center text-center">
                    <div>
                      <MessageCircle className="mx-auto size-7 text-white/15" />
                      <p className="mt-3 text-sm text-white/38">进入直播间后暂无新弹幕</p>
                      <p className="mt-1 text-xs text-white/25">旧弹幕可在顶部「弹幕历史」中拖动查看</p>
                    </div>
                  </div>
                )}
              </div>
            ) : (
              <div className="flex min-h-0 flex-1 flex-col">
                <div className="shrink-0 border-b border-white/6 bg-white/[.02] px-4 py-2 text-[11px] text-white/40">
                  最多保留最新 {HISTORY_MAX_ITEMS} 条弹幕，持续发送新弹幕时挤出最旧记录 · 可拖动浏览
                </div>
                <div className="min-h-0 flex-1 overflow-y-auto px-4 py-3">
                  {historyLoading && !historyMessages.length ? (
                    <div className="grid h-full min-h-72 place-items-center text-white/45">
                      <span className="inline-flex items-center gap-2 text-xs"><LoaderCircle className="size-4 animate-spin" />正在加载历史弹幕…</span>
                    </div>
                  ) : historyError ? (
                    <div className="grid h-full min-h-72 place-items-center text-center">
                      <div>
                        <p className="text-xs text-red-300">{historyError}</p>
                        <Button type="button" variant="outline" size="sm" className="mt-3" onClick={() => void loadHistory(false)}>重试</Button>
                      </div>
                    </div>
                  ) : historyMessages.length ? (
                    <div className="space-y-1">
                      {hasMoreHistory && (
                        <Button variant="ghost" size="sm" disabled={historyLoading} onClick={() => void loadHistory(true)} className="mb-2 w-full text-xs text-white/55">
                          {historyLoading ? <LoaderCircle className="size-3.5 animate-spin" /> : <Clock3 className="size-3.5" />}加载更早弹幕
                        </Button>
                      )}
                      {historyMessages.map((message) => (
                        <ChatMessage key={`history-${message.message_id || `${message.room_seq}-${message.id}`}`} message={message} showTime />
                      ))}
                      <div ref={historyEndRef} />
                    </div>
                  ) : (
                    <div className="grid h-full min-h-72 place-items-center text-center">
                      <div>
                        <History className="mx-auto size-7 text-white/15" />
                        <p className="mt-3 text-sm text-white/38">暂无历史弹幕</p>
                        <p className="mt-1 text-xs text-white/22">发送新弹幕后会留存在此处，超出上限时淘汰最旧记录</p>
                      </div>
                    </div>
                  )}
                </div>
              </div>
            )}

            <form onSubmit={submit} className="shrink-0 border-t border-white/8 p-3"><div className="flex gap-2"><Input value={content} onChange={(e) => setContent(e.target.value)} maxLength={500} disabled={room.status !== 1} placeholder={!user ? '登录后发送弹幕' : room.status === 1 ? '发送一条友善的弹幕…' : '直播已结束'} className="h-10 bg-white/4" /><Button type="submit" size="icon-lg" disabled={room.status !== 1 || connection !== 'open'} className="bg-[#ff4d3d] hover:bg-[#ff6356]" aria-label="发送弹幕"><Send /></Button></div><div className="mt-2 flex items-center justify-between px-1 text-[10px] text-white/25"><span>{deliveryMode === 'sampled' ? '直播间人气火热，消息持续更新中' : '友善互动，一起分享此刻'}</span><span>{content.length}/500</span></div></form>
          </aside>
        </div>
      </main>
      <AuthDialog open={authOpen} onOpenChange={setAuthOpen} />
    </div>
  );
}

function ChatMessage({ message, showTime = false }: { message: DanmakuMessage; showTime?: boolean }) {
  const timeText = showTime && message.created_at
    ? new Date(message.created_at).toLocaleTimeString('zh-CN', { hour: '2-digit', minute: '2-digit', second: '2-digit' })
    : '';
  return <div className="group flex gap-2 rounded-lg px-2 py-2 hover:bg-white/[.035]"><Avatar size="sm"><AvatarFallback className="bg-white/6 text-[10px] text-white/45">{(message.user_name || '?').slice(0, 1).toUpperCase()}</AvatarFallback></Avatar><div className="min-w-0 flex-1"><div className="flex items-center gap-2"><span className="truncate text-xs font-medium text-[#ff8a80]">{message.user_name || `用户 ${message.user_id}`}</span>{timeText && <span className="ml-auto shrink-0 text-[10px] tabular-nums text-white/30">{timeText}</span>}</div><p className="mt-0.5 break-words text-[13px] leading-5 text-white/72">{message.content}</p><ReportButton kind="danmaku" id={message.message_id}/></div></div>;
}
