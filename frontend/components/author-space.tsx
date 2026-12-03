'use client';

import { useEffect, useRef, useState } from 'react';
import Link from 'next/link';
import Image from 'next/image';
import {
  ArrowLeft,
  ArrowUpRight,
  Bell,
  Bookmark,
  Camera,
  Check,
  Clock3,
  FileText,
  Film,
  LayoutDashboard,
  LoaderCircle,
  PenLine,
  Play,
  RadioTower,
  RotateCcw,
  Sparkles,
  Upload,
  Users,
  X,
  type LucideIcon,
} from 'lucide-react';
import { AppHeader } from '@/components/app-header';
import { useAuth } from '@/components/auth-provider';
import { FollowButton } from '@/components/follow-button';
import { Avatar, AvatarFallback, AvatarImage } from '@/components/ui/avatar';
import { videoDate, videoDuration } from '@/components/creator-video-ui';
import { api, ApiError } from '@/lib/api';
import { PostsList } from '@/components/posts-list';
import type { FollowUserPage, PublicUser, VideoPage } from '@/lib/types';

export type SpaceTab = 'videos' | 'followers' | 'following';

export function AuthorSpace({ userId, initialTab = 'videos' }: { userId: string; initialTab?: SpaceTab }) {
  const { apiBase, user, loading, updateUser, refresh } = useAuth();
  return <><AppHeader /><SpaceContent key={`${apiBase}:${userId}:${user?.user_id ?? 'guest'}`} base={apiBase} userId={userId} initialTab={initialTab} viewerId={user ? String(user.user_id) : ''} profileVersion={user?.profile_version} authLoading={loading} onAuthUserUpdate={updateUser} onAuthRefresh={refresh} /></>;
}

function SpaceContent({ base, userId, initialTab, viewerId, profileVersion, authLoading, onAuthUserUpdate, onAuthRefresh }: { base: string; userId: string; initialTab: SpaceTab; viewerId: string; profileVersion?: number; authLoading: boolean; onAuthUserUpdate: (next: import('@/lib/types').User) => void; onAuthRefresh: () => Promise<void> }) {
  const [tab, setTab] = useState<SpaceTab>(initialTab);
  const [prevInitialTab, setPrevInitialTab] = useState(initialTab);
  if (prevInitialTab !== initialTab) {
    setPrevInitialTab(initialTab);
    setTab(initialTab);
  }
  const [author, setAuthor] = useState<PublicUser | null>(null);
  const [page, setPage] = useState<VideoPage | null>(null);
  const [error, setError] = useState('');
  const [pageError, setPageError] = useState('');
  const [busy, setBusy] = useState(false);
  const [profileBusy, setProfileBusy] = useState(false);
  const [profileError, setProfileError] = useState('');
  const [profileNotice, setProfileNotice] = useState('');
  const [editingBio, setEditingBio] = useState(false);
  const [bioDraft, setBioDraft] = useState('');
  const [retry, setRetry] = useState(0);
  const pending = useRef(false);
  const pagination = useRef<AbortController | null>(null);
  const avatarInputRef = useRef<HTMLInputElement | null>(null);
  const isOwner = !!viewerId && viewerId === author?.user_id;

  useEffect(() => {
    const controller = new AbortController();
    void Promise.all([api.publicUser(base, userId, controller.signal), api.authorVideos(base, userId, '', controller.signal)])
      .then(([profile, videos]) => {
        if (!controller.signal.aborted) {
          setAuthor(profile.data);
          setBioDraft(profile.data.bio || '');
          setPage(videos.data);
          setError('');
        }
      }).catch((err: unknown) => {
        if (!controller.signal.aborted) setError(err instanceof Error ? err.message : '主页读取失败');
      });
    return () => { controller.abort(); pagination.current?.abort(); };
  }, [base, userId, retry]);

  async function handleAvatarSelect(file: File) {
    if (profileBusy) return;
    if (!['image/jpeg', 'image/png'].includes(file.type)) {
      setProfileError('仅支持 JPEG 或 PNG 格式图片');
      setProfileNotice('');
      return;
    }
    if (file.size > 2 * 1024 * 1024) {
      setProfileError('头像图片不能超过 2MiB');
      setProfileNotice('');
      return;
    }
    setProfileBusy(true);
    setProfileError('');
    setProfileNotice('');
    try {
      const { data } = await api.uploadAvatar(base, file, profileVersion);
      setAuthor((prev) => prev ? { ...prev, avatar_url: data.avatar_url || '' } : prev);
      onAuthUserUpdate(data);
      setProfileNotice('头像已更新');
    } catch (err) {
      if (err instanceof ApiError && err.status === 409) {
        void onAuthRefresh();
        setRetry((v) => v + 1);
      }
      setProfileError(err instanceof Error ? err.message : '头像上传失败');
    } finally {
      setProfileBusy(false);
    }
  }

  async function handleResetAvatar() {
    if (profileBusy) return;
    setProfileBusy(true);
    setProfileError('');
    setProfileNotice('');
    try {
      const { data } = await api.updateProfile(base, { avatar_url: '', profile_version: profileVersion });
      setAuthor((prev) => prev ? { ...prev, avatar_url: data.avatar_url || '' } : prev);
      onAuthUserUpdate(data);
      setProfileNotice('已恢复默认头像');
    } catch (err) {
      if (err instanceof ApiError && err.status === 409) {
        void onAuthRefresh();
        setRetry((v) => v + 1);
      }
      setProfileError(err instanceof Error ? err.message : '恢复默认头像失败');
    } finally {
      setProfileBusy(false);
    }
  }

  async function handleSaveBio() {
    if (profileBusy) return;
    const trimmed = bioDraft.trim();
    if (Array.from(trimmed).length > 500) {
      setProfileError('个人简介最多 500 字');
      return;
    }
    setProfileBusy(true);
    setProfileError('');
    setProfileNotice('');
    try {
      const { data } = await api.updateProfile(base, { bio: trimmed, profile_version: profileVersion });
      setAuthor((prev) => prev ? { ...prev, bio: data.bio ?? trimmed } : prev);
      setBioDraft(data.bio ?? trimmed);
      onAuthUserUpdate(data);
      setEditingBio(false);
      setProfileNotice('个人简介已更新');
    } catch (err) {
      if (err instanceof ApiError && err.status === 409) {
        void onAuthRefresh();
        setRetry((v) => v + 1);
      }
      setProfileError(err instanceof Error ? err.message : '简介更新失败');
    } finally {
      setProfileBusy(false);
    }
  }

  async function loadMore() {
    if (!page?.has_more || pending.current) return;
    pending.current = true;
    setBusy(true);
    setPageError('');
    const controller = new AbortController();
    pagination.current = controller;
    try {
      const { data } = await api.authorVideos(base, userId, page.next_cursor, controller.signal);
      if (!controller.signal.aborted) setPage((previous) => {
        const seen = new Set(previous?.items.map((item) => item.video_id));
        return { ...data, items: [...(previous?.items || []), ...data.items.filter((item) => !seen.has(item.video_id))] };
      });
    } catch (err) {
      if (!controller.signal.aborted) setPageError(err instanceof Error ? err.message : '加载失败');
    } finally {
      pending.current = false;
      if (!controller.signal.aborted) setBusy(false);
    }
  }

  return <main className="mx-auto max-w-6xl px-4 py-6 sm:px-6 sm:py-10">
    <Link href="/video" className="mb-6 inline-flex items-center gap-2 text-sm text-white/50 hover:text-white"><ArrowLeft className="size-4" />浏览视频</Link>
    {error ? <div className="creator-panel p-8"><p role="alert" className="text-red-300">{error}</p><button type="button" className="creator-secondary mt-4" onClick={() => { setError(''); setRetry((value) => value + 1); }}>重新加载</button></div>
      : !author || !page ? <p className="flex items-center gap-2 py-16 text-white/50"><LoaderCircle className="size-5 animate-spin" />正在加载作者主页…</p>
      : <>
        <section className="creator-panel overflow-hidden">
          <div className="h-28 border-b border-white/5 bg-gradient-to-r from-[#ff4d3d]/20 via-[#8f536b]/10 to-[#11151d] sm:h-36" />
          <div className="relative px-5 pb-7 sm:px-8">
            <div className="-mt-9 mb-4 flex flex-wrap items-end gap-4">
              <div className="relative">
                <Avatar className="size-20 border-4 border-[#0f1219] text-2xl"><AvatarImage src={author.avatar_url || undefined} /><AvatarFallback>{author.user_name.slice(0, 1)}</AvatarFallback></Avatar>
                {!authLoading && isOwner && (
                  <>
                    <input
                      ref={avatarInputRef}
                      type="file"
                      className="sr-only"
                      accept="image/jpeg,image/png"
                      aria-label="选择头像图片"
                      disabled={profileBusy}
                      onChange={(event) => {
                        const file = event.target.files?.[0];
                        event.target.value = '';
                        if (file) void handleAvatarSelect(file);
                      }}
                    />
                    <button
                      type="button"
                      disabled={profileBusy}
                      aria-label="更换头像"
                      title="更换头像（JPEG/PNG，≤2MiB）"
                      onClick={() => avatarInputRef.current?.click()}
                      className="absolute right-0 bottom-0 grid size-7 place-items-center rounded-full border border-white/15 bg-[#191f2b] text-white/85 shadow transition hover:border-[#ff786c]/60 hover:bg-[#ff4d3d] hover:text-white disabled:opacity-50"
                    >
                      {profileBusy ? <LoaderCircle className="size-3.5 animate-spin" /> : <Camera className="size-3.5" />}
                    </button>
                  </>
                )}
              </div>
              {!authLoading && isOwner && (
                <div className="flex flex-wrap items-center gap-2 pb-1">
                  <button
                    type="button"
                    disabled={profileBusy}
                    onClick={() => avatarInputRef.current?.click()}
                    className="inline-flex items-center gap-1.5 rounded-full border border-white/12 bg-white/[.04] px-3 py-1.5 text-xs text-white/75 transition hover:border-[#ff786c]/40 hover:text-white disabled:opacity-50"
                  >
                    <Camera className="size-3.5" />更换头像
                  </button>
                  {author.avatar_url && (
                    <button
                      type="button"
                      disabled={profileBusy}
                      onClick={() => void handleResetAvatar()}
                      className="inline-flex items-center gap-1.5 rounded-full border border-white/10 bg-transparent px-3 py-1.5 text-xs text-white/45 transition hover:border-white/25 hover:text-white/80 disabled:opacity-50"
                    >
                      <RotateCcw className="size-3" />恢复默认
                    </button>
                  )}
                </div>
              )}
            </div>
            <div className="flex flex-wrap items-start justify-between gap-5">
              <div className="min-w-0 flex-1">
                <h1 className="break-words text-2xl font-bold">{author.user_name}</h1>
                {editingBio && isOwner ? (
                  <div className="mt-3 max-w-xl space-y-2.5">
                    <textarea
                      value={bioDraft}
                      onChange={(event) => setBioDraft(event.target.value)}
                      maxLength={500}
                      rows={3}
                      disabled={profileBusy}
                      placeholder="写一段个人简介，让大家认识你…"
                      className="creator-input w-full resize-y text-sm leading-6"
                    />
                    <div className="flex flex-wrap items-center gap-2.5">
                      <button
                        type="button"
                        disabled={profileBusy}
                        onClick={() => void handleSaveBio()}
                        className="creator-primary py-1.5 text-xs"
                      >
                        {profileBusy ? <LoaderCircle className="size-3.5 animate-spin" /> : <Check className="size-3.5" />}保存简介
                      </button>
                      <button
                        type="button"
                        disabled={profileBusy}
                        onClick={() => { setEditingBio(false); setBioDraft(author.bio || ''); setProfileError(''); }}
                        className="creator-secondary py-1.5 text-xs"
                      >
                        <X className="size-3.5" />取消
                      </button>
                      <span className="ml-auto text-xs tabular-nums text-white/35">{Array.from(bioDraft).length} / 500</span>
                    </div>
                  </div>
                ) : (
                  <p className="mt-2 whitespace-pre-wrap break-words text-sm text-white/50">{author.bio || '这位创作者还没有填写简介。'}</p>
                )}
              </div>
              {!authLoading && (isOwner ? (
                <div className="flex flex-wrap items-center gap-2.5">
                  {!editingBio && (
                    <button
                      type="button"
                      disabled={profileBusy}
                      onClick={() => { setBioDraft(author.bio || ''); setEditingBio(true); setProfileError(''); setProfileNotice(''); }}
                      className="creator-secondary py-1.5 text-xs"
                    >
                      <PenLine className="size-3.5" />编辑简介
                    </button>
                  )}
                  <span className="rounded-full border border-[#ff786c]/20 bg-[#ff4d3d]/10 px-4 py-2 text-xs font-semibold text-[#ff8a80]">我的主页</span>
                </div>
              ) : <FollowButton userId={author.user_id} showProfileLinks={false} onChange={(state) => setAuthor((value) => value ? { ...value, follower_count: state.follower_count } : value)} />)}
            </div>
            {profileError && <p role="alert" className="mt-3 text-xs text-red-300">{profileError}</p>}
            {profileNotice && <output className="mt-3 block text-xs text-emerald-300">{profileNotice}</output>}
            <dl className="mt-6 flex flex-wrap gap-3 text-sm">
              {([
                ['videos', author.video_count, '投稿'],
                ['followers', author.follower_count, '粉丝'],
                ['following', author.following_count, '关注'],
              ] as const).map(([key, count, label]) => (
                <button
                  key={key}
                  type="button"
                  onClick={() => {
                    setTab(key);
                    window.history.replaceState(window.history.state, '', `/space/${encodeURIComponent(userId)}?tab=${key}`);
                  }}
                  aria-pressed={tab === key}
                  className={`rounded-xl border px-4 py-2.5 text-left transition ${tab === key ? 'border-[#ff4d3d]/45 bg-[#ff4d3d]/10 text-white' : 'border-white/8 bg-white/[0.02] text-white/75 hover:border-white/20 hover:text-white'}`}
                >
                  <dt className="text-xs text-white/45">{label}</dt>
                  <dd className="mt-1 text-lg font-semibold tabular-nums">{count}</dd>
                </button>
              ))}
            </dl>
          </div>
        </section>
        {isOwner && <PersonalHub />}
        {tab === 'videos' ? (
          <>
            <section className="mt-8"><h2 className="mb-5 border-b border-white/8 pb-4 font-semibold">发布动态</h2><PostsList author={author.user_id} /></section>
            <section className="mt-8">
              <div className="mb-5 flex items-center gap-2 border-b border-white/8 pb-4"><Film className="size-5 text-[#ff6b5e]" /><h2 className="font-semibold">视频投稿</h2><span className="ml-auto text-xs text-white/40">最新投稿在前</span></div>
              {page.items.length === 0 ? <div className="creator-panel py-16 text-center"><Film className="mx-auto mb-3 size-8 text-white/20" /><p className="text-white/50">还没有公开的视频</p></div>
                : <div className="grid gap-5 sm:grid-cols-2 lg:grid-cols-3">
                  {page.items.map((video) => <Link key={video.video_id} href={`/video/${video.video_id}`} className="group min-w-0 overflow-hidden rounded-xl border border-white/8 bg-[#0f1219] transition hover:border-[#ff4d3d]/40">
                    <div className="relative grid aspect-video place-items-center overflow-hidden bg-gradient-to-br from-white/5 to-black">
                      {video.cover_url ? (
                        <Image src={video.cover_url} alt="" fill sizes="(max-width: 640px) 100vw, 33vw" unoptimized className="object-cover transition duration-300 group-hover:scale-105" />
                      ) : (
                        <Play className="size-10 text-white/25 transition group-hover:text-[#ff6b5e]" />
                      )}
                      <span className="absolute bottom-2 right-2 rounded bg-black/70 px-1.5 py-0.5 text-xs tabular-nums">{videoDuration(video.duration_ms)}</span>
                    </div>
                    <div className="p-4"><h3 className="line-clamp-2 break-words font-medium group-hover:text-[#ff6b5e]">{video.title}</h3><p className="mt-3 text-xs text-white/40">{videoDate(video.published_at || video.created_at)} 发布</p></div>
                  </Link>)}
                </div>}
              {pageError && <p role="alert" className="mt-5 text-center text-sm text-red-300">{pageError}</p>}
              <div className="mt-8 flex justify-center">{page.has_more ? <button type="button" className="creator-secondary" disabled={busy} onClick={() => void loadMore()}>{busy && <LoaderCircle className="size-4 animate-spin" />}{busy ? '加载中…' : pageError ? '重试加载' : '加载更多'}</button> : page.items.length > 0 && <p className="text-xs text-white/30">已展示全部投稿</p>}</div>
            </section>
          </>
        ) : (
          <FollowUsersTab
            key={`${base}:${userId}:${tab}`}
            base={base}
            userId={author.user_id}
            kind={tab}
          />
        )}
      </>}
  </main>;
}

function FollowUsersTab({ base, userId, kind }: { base: string; userId: string; kind: 'followers' | 'following' }) {
  const [data, setData] = useState<FollowUserPage | null>(null);
  const [error, setError] = useState('');
  const [busy, setBusy] = useState(false);
  const pending = useRef(false);

  useEffect(() => {
    const c = new AbortController();
    const fetchPage = kind === 'followers' ? api.userFollowers : api.userFollowing;
    void fetchPage(base, userId, '', c.signal).then(({ data: res }) => {
      if (!c.signal.aborted) { setData(res); setError(''); }
    }).catch((err: unknown) => {
      if (!c.signal.aborted) setError(err instanceof Error ? err.message : '列表加载失败');
    });
    return () => c.abort();
  }, [base, userId, kind]);

  async function loadMore() {
    if (!data?.has_more || !data.next_cursor || pending.current) return;
    pending.current = true;
    setBusy(true);
    setError('');
    try {
      const fetchPage = kind === 'followers' ? api.userFollowers : api.userFollowing;
      const { data: res } = await fetchPage(base, userId, data.next_cursor);
      setData((prev) => {
        const seen = new Set(prev?.items.map((i) => i.user_id));
        return { ...res, items: [...(prev?.items || []), ...res.items.filter((i) => !seen.has(i.user_id))] };
      });
    } catch (err) {
      setError(err instanceof Error ? err.message : '加载更多失败');
    } finally {
      pending.current = false;
      setBusy(false);
    }
  }

  return (
    <section className="mt-8">
      <div className="mb-5 flex items-center gap-2 border-b border-white/8 pb-4">
        <Users className="size-5 text-[#ff6b5e]" />
        <h2 className="font-semibold">{kind === 'followers' ? '粉丝列表' : '关注列表'}</h2>
        <span className="ml-auto text-xs text-white/40">{data ? `已加载 ${data.items.length} 位用户` : ''}</span>
      </div>
      {error && <p role="alert" className="mb-4 text-sm text-red-300">{error}</p>}
      {!data && !error ? (
        <div className="min-h-48" />
      ) : data && data.items.length === 0 ? (
        <div className="creator-panel py-16 text-center">
          <Users className="mx-auto mb-3 size-8 text-white/20" />
          <p className="text-white/50">{kind === 'followers' ? '还没有粉丝' : '还没有关注任何人'}</p>
        </div>
      ) : (
        <div className="grid gap-4 sm:grid-cols-2">
          {data?.items.map((item) => (
            <div key={item.user_id} className="creator-panel flex items-center justify-between gap-4 p-4">
              <div className="flex min-w-0 items-center gap-3">
                <Link href={`/space/${item.user_id}`} className="shrink-0">
                  <Avatar>
                    <AvatarImage src={item.avatar_url || undefined} />
                    <AvatarFallback>{(item.user_name || '?').slice(0, 1)}</AvatarFallback>
                  </Avatar>
                </Link>
                <div className="min-w-0">
                  <Link href={`/space/${item.user_id}`} className="block truncate font-medium hover:text-[#ff8a80]">
                    {item.user_name}
                  </Link>
                  <p className="mt-0.5 truncate text-xs text-white/45">{item.bio || '这个人还没有填写简介'}</p>
                  <div className="mt-1.5 flex items-center gap-2 text-[11px] text-white/40">
                    <Link href={`/space/${item.user_id}?tab=videos`} className="hover:text-[#ff8a80]">投稿</Link>
                    <span aria-hidden="true">·</span>
                    <Link href={`/space/${item.user_id}?tab=followers`} className="hover:text-[#ff8a80]">粉丝</Link>
                    <span aria-hidden="true">·</span>
                    <Link href={`/space/${item.user_id}?tab=following`} className="hover:text-[#ff8a80]">关注</Link>
                  </div>
                </div>
              </div>
              <FollowButton userId={item.user_id} showProfileLinks={false} />
            </div>
          ))}
        </div>
      )}
      {data?.has_more && (
        <div className="mt-8 flex justify-center">
          <button type="button" className="creator-secondary" disabled={busy} onClick={() => void loadMore()}>
            {busy && <LoaderCircle className="size-4 animate-spin" />}
            {busy ? '加载中…' : '加载更多'}
          </button>
        </div>
      )}
    </section>
  );
}

const personalLinks: Array<{ href: string; title: string; description: string; icon: LucideIcon }> = [
  { href: '/studio', title: '投稿中心', description: '管理视频草稿、审核和发布状态', icon: LayoutDashboard },
  { href: '/posts', title: '我的动态', description: '管理动态内容和草稿', icon: FileText },
  { href: '/posts/new', title: '发布动态', description: '分享文字、图片和创作近况', icon: PenLine },
  { href: '/dynamic', title: '关注动态', description: '查看关注作者的最新内容', icon: Sparkles },
  { href: '/live#studio', title: '直播中心', description: '创建房间并获取推流信息', icon: RadioTower },
  { href: '/me/favorites', title: '我的收藏', description: '回看收藏过的视频', icon: Bookmark },
  { href: '/me/history', title: '观看历史', description: '继续上次没有看完的内容', icon: Clock3 },
  { href: '/messages', title: '消息中心', description: '查看回复、关注和审核通知', icon: Bell },
];

function PersonalHub() {
  return <section className="creator-panel mt-6 p-5 sm:p-7" aria-label="个人中心">
    <div className="flex flex-wrap items-end justify-between gap-4 border-b border-white/8 pb-5">
      <div><p className="text-[10px] font-semibold tracking-[.18em] text-[#ff786c]">PERSONAL CENTER</p><h2 className="mt-2 text-xl font-bold">我的空间</h2></div>
      <Link href="/upload" className="creator-primary"><Upload className="size-4" />发布视频</Link>
    </div>
    <div className="mt-5 grid gap-3 sm:grid-cols-2 lg:grid-cols-4">
      {personalLinks.map(({ href, title, description, icon: Icon }) => <Link key={href} href={href} className="group relative min-h-28 rounded-xl border border-white/8 bg-white/[.025] p-4 transition hover:-translate-y-0.5 hover:border-[#ff786c]/30 hover:bg-white/[.045]">
        <div className="mb-4 grid size-9 place-items-center rounded-lg bg-white/5 text-white/55 transition group-hover:bg-[#ff4d3d]/10 group-hover:text-[#ff8a80]"><Icon className="size-4" /></div>
        <h3 className="text-sm font-semibold">{title}</h3><p className="mt-1.5 pr-5 text-xs leading-5 text-white/35">{description}</p><ArrowUpRight className="absolute right-4 top-4 size-3.5 text-white/20 transition group-hover:text-[#ff8a80]" />
      </Link>)}
    </div>
  </section>;
}
