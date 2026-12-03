'use client';

import Link from 'next/link';
import { CreatorAccess, CreatorShell } from '@/components/creator-shell';
import { useAuth } from '@/components/auth-provider';
import { PostsList } from '@/components/posts-list';

export default function MyPostsPage() {
  const { user, loading } = useAuth();
  return (
    <CreatorShell active="posts">
      <div className="mx-auto max-w-3xl">
        <div className="mb-7 flex items-center justify-between">
          <h1 className="text-2xl font-bold">我的动态</h1>
          <Link className="creator-primary" href="/posts/new">发布动态</Link>
        </div>
        {loading || !user ? <CreatorAccess loading={loading} /> : <PostsList />}
      </div>
    </CreatorShell>
  );
}
