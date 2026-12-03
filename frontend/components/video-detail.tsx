'use client';

import { useEffect, useState } from 'react';
import Link from 'next/link';
import { ArrowLeft } from 'lucide-react';
import { AppHeader } from '@/components/app-header';
import { AuthorCard } from '@/components/author-card';
import { ContentActions } from '@/components/content-actions';
import { ContentComments } from '@/components/content-comments';
import { VideoPlayer } from '@/components/video-player';
import { useAuth } from '@/components/auth-provider';
import { api } from '@/lib/api';
import type { Video } from '@/lib/types';

export function VideoDetail({ videoId }: { videoId: string }) {
  const { apiBase, user } = useAuth();
  const [result, setResult] = useState<{
    id: string;
    video?: Video;
    error?: string;
  } | null>(null);

  useEffect(() => {
    const controller = new AbortController();

    void api
      .videoDetail(apiBase, videoId, controller.signal)
      .then(({ data }) => {
        if (!controller.signal.aborted) {
          setResult({ id: videoId, video: data });
        }
      })
      .catch((error: unknown) => {
        if (!controller.signal.aborted) {
          setResult({
            id: videoId,
            error: error instanceof Error ? error.message : '视频读取失败',
          });
        }
      });

    return () => controller.abort();
  }, [apiBase, videoId]);

  const current = result?.id === videoId ? result : null;
  const video = current?.video;

  return (
    <div className="min-h-screen bg-[#080a0f]">
      <AppHeader />
      <main className="mx-auto max-w-[1440px] px-4 pb-12 pt-5 sm:px-6 lg:px-8">
        <div className="mb-3">
          <Link
            href="/video"
            className="inline-flex items-center gap-1.5 text-xs text-white/45 transition hover:text-white"
          >
            <ArrowLeft className="size-3.5" />
            返回视频广场
          </Link>
        </div>

        {!current && <div className="min-h-96" />}

        {current?.error && (
          <p role="alert" className="mt-6 text-red-400">
            {current.error}
          </p>
        )}

        {video && (
          <VideoPlayer
            key={`${apiBase}:${user?.user_id}:${video.video_id}`}
            video={video}
            sidebarTop={<AuthorCard userId={video.owner_id} className="mt-0" />}
            belowPlayer={
              <>
                <ContentActions kind="video" id={video.video_id} />
                <div className="mt-4 rounded-xl border border-white/8 bg-[#0f1219] p-4">
                  <p className="whitespace-pre-wrap break-words text-sm leading-6 text-white/75">
                    {video.description || '作者还没有填写简介'}
                  </p>
                </div>
                <ContentComments targetType="video" targetID={video.video_id} />
              </>
            }
          />
        )}
      </main>
    </div>
  );
}
