'use client';

import { useEffect, useState } from 'react';
import Link from 'next/link';
import { useAuth } from '@/components/auth-provider';
import { Avatar, AvatarFallback, AvatarImage } from '@/components/ui/avatar';
import { FollowButton } from '@/components/follow-button';
import { api } from '@/lib/api';
import type { PublicUser } from '@/lib/types';

export function AuthorCard({ userId, className = 'mt-4' }: { userId: string; className?: string }) {
  const { apiBase } = useAuth();
  return <AuthorContent key={`${apiBase}:${userId}`} base={apiBase} userId={userId} className={className} />;
}

function AuthorContent({ base, userId, className }: { base: string; userId: string; className: string }) {
  const [author, setAuthor] = useState<PublicUser | null>(null);
  useEffect(() => {
    const controller = new AbortController();
    void api.publicUser(base, userId, controller.signal).then(({ data }) => {
      if (!controller.signal.aborted) setAuthor(data);
    }).catch(() => { /* The author page remains accessible if this optional card fails. */ });
    return () => controller.abort();
  }, [base, userId]);
  return (
    <div className={`${className} flex flex-wrap items-center justify-between gap-4 rounded-xl border border-white/8 bg-[#0f1219] p-4`}>
      <div className="flex min-w-0 items-center gap-3">
        <Link href={`/space/${userId}`} className="shrink-0">
          <Avatar>
            <AvatarImage src={author?.avatar_url || undefined} />
            <AvatarFallback>{author?.user_name.slice(0, 1) || 'UP'}</AvatarFallback>
          </Avatar>
        </Link>
        <div className="min-w-0">
          <Link href={`/space/${userId}`} className="block truncate font-semibold hover:text-[#ff6b5e]">
            {author?.user_name || `作者 #${userId}`}
          </Link>
          <div className="mt-1 flex flex-wrap items-center gap-2 text-xs text-white/45">
            <Link href={`/space/${userId}?tab=followers`} className="hover:text-[#ff8a80] tabular-nums">
              {author ? `${author.follower_count} 粉丝` : '粉丝'}
            </Link>
            <span aria-hidden="true">·</span>
            <Link href={`/space/${userId}?tab=following`} className="hover:text-[#ff8a80] tabular-nums">
              {author ? `${author.following_count} 关注` : '关注'}
            </Link>
            <span aria-hidden="true">·</span>
            <Link href={`/space/${userId}?tab=videos`} className="hover:text-[#ff8a80] tabular-nums">
              {author ? `${author.video_count} 投稿` : '投稿'}
            </Link>
          </div>
        </div>
      </div>
      <FollowButton
        userId={userId}
        showProfileLinks={false}
        onChange={(state) => setAuthor((value) => (value ? { ...value, follower_count: state.follower_count } : value))}
      />
    </div>
  );
}
