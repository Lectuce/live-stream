import { AuthorSpace, type SpaceTab } from '@/components/author-space';

function normalizeTab(raw?: string | string[]): SpaceTab {
  const val = Array.isArray(raw) ? raw[0] : raw;
  if (val === 'followers' || val === 'following') return val;
  return 'videos';
}

export default async function SpacePage({
  params,
  searchParams,
}: {
  params: Promise<{ id: string }>;
  searchParams: Promise<{ tab?: string | string[] }>;
}) {
  const { id } = await params;
  const query = await searchParams;
  return <AuthorSpace userId={id} initialTab={normalizeTab(query.tab)} />;
}
