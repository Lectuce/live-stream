'use client';

import { useCallback, useEffect, useMemo, useRef, useState } from 'react';
import Link from 'next/link';
import { ArrowRight, Flame, LoaderCircle, Radio, RefreshCw, Search } from 'lucide-react';
import { AppHeader } from '@/components/app-header';
import { RoomCard } from '@/components/room-card';
import { RoomStudio } from '@/components/room-studio';
import { FollowingLive } from '@/components/following-live';
import { Button } from '@/components/ui/button';
import { Input } from '@/components/ui/input';
import { Skeleton } from '@/components/ui/skeleton';
import { api } from '@/lib/api';
import type { Room } from '@/lib/types';
import { useAuth } from '@/components/auth-provider';

export default function LiveHomePage() {
  const { apiBase, user } = useAuth();
  const [rooms, setRooms] = useState<Room[]>([]);
  const [nextCursor, setNextCursor] = useState('');
  const [hasMore, setHasMore] = useState(false);
  const [loading, setLoading] = useState(true);
  const [loadingMore, setLoadingMore] = useState(false);
  const [error, setError] = useState('');
  const [loadMoreError, setLoadMoreError] = useState('');
  const [query, setQuery] = useState('');
  const abortRef = useRef<AbortController | null>(null);
  const loadingMoreRef = useRef(false);

  const load = useCallback(async () => {
    abortRef.current?.abort();
    const controller = new AbortController();
    abortRef.current = controller;
    setLoading(true);
    setError('');
    setLoadMoreError('');
    try {
      const page = (await api.liveFeed(apiBase, '', 20, controller.signal)).data;
      if (controller.signal.aborted) return;
      setRooms(page.items || []);
      setNextCursor(page.next_cursor || '');
      setHasMore(Boolean(page.has_more));
    } catch (err) {
      if (!controller.signal.aborted) {
        setError(err instanceof Error ? err.message : '加载失败');
      }
    } finally {
      if (!controller.signal.aborted) setLoading(false);
    }
  }, [apiBase]);

  const loadMore = useCallback(async () => {
    if (loadingMoreRef.current || !hasMore || !nextCursor) return;
    loadingMoreRef.current = true;
    setLoadingMore(true);
    setLoadMoreError('');
    try {
      const page = (await api.liveFeed(apiBase, nextCursor, 20)).data;
      setRooms((prev) => {
        const seen = new Set(prev.map((item) => item.room_id));
        const added = (page.items || []).filter((item) => !seen.has(item.room_id));
        return [...prev, ...added];
      });
      setNextCursor(page.next_cursor || '');
      setHasMore(Boolean(page.has_more));
    } catch (err) {
      setLoadMoreError(err instanceof Error ? err.message : '加载失败');
    } finally {
      loadingMoreRef.current = false;
      setLoadingMore(false);
    }
  }, [apiBase, hasMore, nextCursor]);

  useEffect(() => {
    queueMicrotask(() => void load());
    return () => { abortRef.current?.abort(); };
  }, [load]);

  const filtered = useMemo(
    () => rooms.filter((room) => `${room.room_title} ${room.owner_username || ''}`.toLowerCase().includes(query.toLowerCase())),
    [query, rooms],
  );

  return (
    <div className="min-h-screen">
      <AppHeader />
      <main className="mx-auto max-w-[1480px] px-4 pb-20 pt-8 sm:px-6 lg:px-8">
        <div className="flex flex-wrap items-center justify-between gap-4 border-b border-white/8 pb-6">
          <div className="flex items-center gap-3">
            <h1 className="text-2xl font-bold tracking-tight sm:text-3xl">直播</h1>
            <Link href="/feed">
              <Button className="h-9 bg-[#ff4d3d] px-4 text-xs hover:bg-[#ff6356]">
                刷直播 <ArrowRight className="size-3.5" />
              </Button>
            </Link>
          </div>
          <div className="flex w-full items-center gap-2 sm:w-auto">
            <div className="relative flex-1 sm:w-72">
              <Search className="absolute left-3 top-1/2 size-4 -translate-y-1/2 text-white/30" />
              <Input
                value={query}
                onChange={(e) => setQuery(e.target.value)}
                className="h-10 border-white/9 bg-white/4 pl-9"
                placeholder="搜索直播间或主播"
              />
            </div>
            <Button variant="outline" size="icon" className="h-10 w-10 shrink-0 border-white/9 bg-white/4" onClick={() => void load()} aria-label="刷新">
              <RefreshCw className="size-4" />
            </Button>
          </div>
        </div>

        <section id="studio" className="mt-6">
          <RoomStudio key={user?.user_id ?? 'guest'} onChanged={load} />
        </section>

        <FollowingLive />

        <section id="live-rooms" className="mt-10 scroll-mt-24">
          <div className="mb-5 flex items-center gap-2">
            <Flame className="size-4 text-[#ff6558]" />
            <h2 className="text-xl font-bold tracking-tight">正在直播</h2>
          </div>

          {loading ? (
            <div className="grid gap-4 sm:grid-cols-2 lg:grid-cols-3 xl:grid-cols-4">
              {Array.from({ length: 8 }).map((_, i) => <Skeleton key={i} className="aspect-[1.12] rounded-xl bg-white/5" />)}
            </div>
          ) : error ? (
            <div className="rounded-xl border border-red-400/15 bg-red-400/5 p-8 text-center">
              <p className="text-red-300">{error}</p>
              <Button variant="outline" className="mt-4" onClick={() => void load()}><RefreshCw />重试</Button>
            </div>
          ) : filtered.length ? (
            <>
              <div className="grid gap-4 sm:grid-cols-2 lg:grid-cols-3 xl:grid-cols-4">
                {filtered.map((room, index) => <RoomCard key={room.room_id} room={room} index={index} />)}
              </div>
              {(hasMore || loadMoreError) && !query && (
                <div className="mt-8 flex flex-col items-center gap-3">
                  {loadMoreError && <p className="text-xs text-red-300">{loadMoreError}</p>}
                  <Button variant="outline" className="border-white/12 bg-white/4 px-6" disabled={loadingMore} onClick={() => void loadMore()}>
                    {loadingMore && <LoaderCircle className="size-4 animate-spin" />}
                    {loadingMore ? '加载中…' : loadMoreError ? '重试' : '加载更多'}
                  </Button>
                </div>
              )}
            </>
          ) : (
            <div className="grid min-h-56 place-items-center rounded-xl border border-dashed border-white/10 bg-white/[.02] text-center">
              <div>
                <Radio className="mx-auto mb-3 size-7 text-white/20" />
                <p className="text-sm text-white/50">{query ? '没有匹配的直播间' : '暂无直播'}</p>
              </div>
            </div>
          )}
        </section>
      </main>
    </div>
  );
}
