'use client';

import Image from 'next/image';
import Link from 'next/link';
import { useCallback, useEffect, useState } from 'react';
import { ArrowRight, CircleStop, Image as ImageIcon, LoaderCircle, Pencil, Play, Plus, Radio, RotateCcw, UploadCloud } from 'lucide-react';
import { Button } from '@/components/ui/button';
import { Input } from '@/components/ui/input';
import { Dialog, DialogContent, DialogDescription, DialogHeader, DialogTitle } from '@/components/ui/dialog';
import { useAuth } from '@/components/auth-provider';
import { api, ApiError } from '@/lib/api';
import type { Room } from '@/lib/types';

export function RoomStudio({ onChanged }: { onChanged: () => void | Promise<void> }) {
  const { user, apiBase, loading: authLoading } = useAuth();
  const [room, setRoom] = useState<Room | null>(null);
  const [credentials, setCredentials] = useState<{server:string;stream_key:string;expires_at:string} | null>(null);
  const [showKey, setShowKey] = useState(false);
  const [loading, setLoading] = useState(false);
  const [open, setOpen] = useState(false);
  const [title, setTitle] = useState('');
  const [error, setError] = useState('');
  const [coverNotice, setCoverNotice] = useState('');
  const [coverBusy, setCoverBusy] = useState(false);
  const [failedCoverUrl, setFailedCoverUrl] = useState('');
  const [action, setAction] = useState<'create' | 'rename' | null>(null);
  const loadMine = useCallback(async () => {
    if (!user) { setRoom(null); return; }
    setLoading(true);
    try { setRoom((await api.myRoom(apiBase)).data); }
    catch (err) { if (!(err instanceof ApiError && err.status === 401)) setError(err instanceof Error ? err.message : '查询失败'); }
    finally { setLoading(false); }
  }, [apiBase, user]);
  useEffect(() => { queueMicrotask(() => void loadMine()); }, [loadMine]);
  useEffect(() => {
    if (!user) return;
    const controller = new AbortController();
    const timer = setInterval(() => { void api.myRoom(apiBase).then(result => { if (!controller.signal.aborted) setRoom(result.data); }).catch(() => {}); }, 5000);
    return () => { controller.abort(); clearInterval(timer); };
  }, [apiBase, user]);

  async function save() {
    if (!title.trim()) return;
    setLoading(true); setError('');
    try {
      const result = action === 'rename' && room ? await api.updateRoom(apiBase, room.room_id, title.trim()) : await api.createRoom(apiBase, title.trim());
      setRoom(result.data); setOpen(false); await onChanged();
    } catch (err) { setError(err instanceof Error ? err.message : '保存失败'); }
    finally { setLoading(false); }
  }

  async function toggleLive() {
    if (!room) return;
    setLoading(true); setError('');
    try {
      if (room.status === 1) { await api.stopRoom(apiBase, room.room_id); setCredentials(null); }
      else setCredentials((await api.startRoom(apiBase, room.room_id, room.room_title)).data);
      await loadMine(); await onChanged();
    } catch (err) { setError(err instanceof Error ? err.message : '操作失败'); }
    finally { setLoading(false); }
  }

  async function uploadCover(file: File | null) {
    if (!room || !file) return;
    const validType = file.type === 'image/jpeg' || file.type === 'image/png' || /\.(jpe?g|png)$/i.test(file.name);
    if (!validType || file.size === 0 || file.size > 2 * 1024 * 1024) {
      setError('封面请上传非空且不超过 2 MiB 的 JPEG 或 PNG 图片');
      return;
    }
    setCoverBusy(true); setError(''); setCoverNotice('');
    try {
      const result = await api.uploadRoomCover(apiBase, room.room_id, file);
      setRoom(result.data);
      setCoverNotice('已更新自定义直播封面');
      await onChanged();
    } catch (err) { setError(err instanceof Error ? err.message : '上传直播封面失败'); }
    finally { setCoverBusy(false); }
  }

  async function resetCover() {
    if (!room) return;
    setCoverBusy(true); setError(''); setCoverNotice('');
    try {
      const result = await api.resetRoomCover(apiBase, room.room_id);
      setRoom(result.data);
      setCoverNotice(result.data.status === 1 ? '已切换为直播流自动抽帧封面' : '已设为默认从直播流抽帧，开播推流后自动截取');
      await onChanged();
    } catch (err) { setError(err instanceof Error ? err.message : '切换直播封面失败'); }
    finally { setCoverBusy(false); }
  }

  if (authLoading) return <div className="h-20 animate-pulse rounded-xl bg-white/4" />;
  if (!user) return null;

  return (
    <>
      <div className="rounded-xl border border-white/8 bg-[#0e1117] p-5 sm:p-6">
        <div className="flex flex-col gap-5 sm:flex-row sm:items-center sm:justify-between">
          <div className="flex items-center gap-4"><div className="grid size-12 shrink-0 place-items-center rounded-xl bg-[#ff4d3d]/10 text-[#ff6255]"><Radio /></div><div><p className="text-xs text-white/40">我的直播间</p><h2 className="mt-1 text-xl font-bold">{room ? room.room_title : '未创建直播间'}</h2><p className="mt-1 text-sm text-white/38">{room ? (room.status === 1 ? '直播中' : `房间 #${room.room_id} · 未开播`) : '暂无直播间'}</p></div></div>
          <div className="flex flex-wrap gap-2">{room ? <><Button variant="outline" onClick={() => { setAction('rename'); setTitle(room.room_title); setOpen(true); }}><Pencil />改名</Button><Button onClick={() => void toggleLive()} disabled={loading} className={room.status === 1 ? 'bg-white text-black hover:bg-white/80' : 'bg-[#ff4d3d] hover:bg-[#ff6356]'}>{loading ? <LoaderCircle className="animate-spin" /> : room.status === 1 ? <CircleStop /> : <Play />}{room.status === 1 ? '结束直播' : '开始直播'}</Button>{room.status === 1 && <Link href={`/rooms/${room.room_id}`}><Button variant="ghost">进入房间 <ArrowRight /></Button></Link>}</> : <Button onClick={() => { setAction('create'); setTitle(''); setOpen(true); }} className="bg-[#ff4d3d] hover:bg-[#ff6356]"><Plus />创建房间</Button>}</div>
        </div>
        {room && <div className="mt-5 flex flex-col gap-4 border-t border-white/8 pt-4 sm:flex-row sm:items-center sm:justify-between">
          <div className="flex items-center gap-3.5">
            <div className="relative aspect-video w-32 shrink-0 overflow-hidden rounded-lg border border-white/10 bg-black/50">
              {room.cover_url && failedCoverUrl !== room.cover_url ? <Image unoptimized fill src={room.cover_url} alt={room.room_title} sizes="128px" className="object-cover" onError={() => setFailedCoverUrl(room.cover_url || '')} /> : <div className="grid size-full place-items-center text-white/30"><ImageIcon className="size-5" /></div>}
            </div>
            <div className="min-w-0 text-xs leading-5">
              <p className="font-medium text-white/80">直播间封面</p>
              <p className="mt-0.5 text-white/40">{room.cover_url ? '当前封面（未设置自定义封面时开播自动从直播流抽帧）' : '默认开播推流后自动从直播流抽帧（JPEG / PNG ≤ 2 MiB）'}</p>
              {coverNotice && <p className="mt-1 text-emerald-300">{coverNotice}</p>}
            </div>
          </div>
          <div className="flex flex-wrap items-center gap-2">
            <label className={`inline-flex h-8 cursor-pointer items-center gap-1.5 rounded-md border border-white/12 bg-white/[.04] px-3 text-xs font-medium text-white/85 transition hover:border-white/25 hover:bg-white/[.08] ${coverBusy ? 'pointer-events-none opacity-45' : ''}`}>
              {coverBusy ? <LoaderCircle className="size-3.5 animate-spin" /> : <UploadCloud className="size-3.5" />}上传自定义封面
              <input type="file" aria-label="上传自定义直播封面" accept="image/jpeg,image/png" disabled={coverBusy} className="sr-only" onChange={event => { void uploadCover(event.target.files?.[0] ?? null); event.target.value = ''; }} />
            </label>
            <Button type="button" size="sm" variant="ghost" disabled={coverBusy} onClick={() => void resetCover()} className="text-xs text-white/60 hover:text-white"><RotateCcw className="size-3.5" />使用直播流抽帧</Button>
          </div>
        </div>}
        {credentials && <div className="mt-5 space-y-3 rounded-xl border border-white/10 bg-black/20 p-4 text-sm">
          <p className="font-semibold">OBS 推流设置</p><p className="text-white/50">选择「自定义」服务，填写以下两项。收到推流后自动开播；停止推流即结束本场，重新开播需领取新密钥。</p>
          <label htmlFor="live-server" className="block">服务器<Input id="live-server" readOnly value={credentials.server} onFocus={event => event.target.select()} className="mt-2" /></label>
          <label htmlFor="live-key" className="block">推流密钥（仅自己可见，请勿分享）<Input id="live-key" readOnly type={showKey ? 'text' : 'password'} value={credentials.stream_key} onFocus={event => event.target.select()} className="mt-2" /></label>
          <button type="button" className="text-xs text-[#ff786c]" onClick={() => setShowKey(value => !value)}>{showKey ? '隐藏密钥' : '显示密钥以便复制'}</button>
          <p className="text-xs text-white/40">首次连接有效期至 {new Date(credentials.expires_at).toLocaleTimeString()}。编码选择 H.264 + AAC，关键帧间隔 2 秒。</p>
          <Button variant="outline" disabled={loading} onClick={() => { void api.stopRoom(apiBase, room!.room_id).then(async () => { setCredentials(null); await loadMine(); await onChanged(); }).catch(err => setError(err instanceof Error ? err.message : '取消失败')); }}>撤销本场推流凭证</Button>
        </div>}
        {error && <p className="mt-4 rounded-lg bg-red-400/8 px-3 py-2 text-sm text-red-300">{error}</p>}
      </div>
      <Dialog open={open} onOpenChange={setOpen}><DialogContent className="border-white/10 bg-[#11151d]"><DialogHeader><DialogTitle>{action === 'rename' ? '修改房间标题' : '创建直播间'}</DialogTitle><DialogDescription>标题长度为 1–100 个字符，之后仍可修改。</DialogDescription></DialogHeader><div className="space-y-3"><Input value={title} onChange={(e) => setTitle(e.target.value)} maxLength={100} className="h-11" placeholder="例如：今晚一起写 Go" /><Button onClick={() => void save()} disabled={loading || !title.trim()} className="h-10 w-full">{loading && <LoaderCircle className="animate-spin" />}保存</Button></div></DialogContent></Dialog>
    </>
  );
}
