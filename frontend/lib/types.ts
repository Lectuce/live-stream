export interface ApiEnvelope<T> { data: T; message: string; }

export type CommentTargetType = 'video' | 'post';

export interface ContentComment {
  comment_id: string; target_type: CommentTargetType; target_id: string; video_id?: string; user_id: string; root_id: string; parent_id: string;
  reply_to_user_id: string; content: string; created_at: string; deleted_at: string | null;
  user_name: string; avatar_url: string; reply_to_user_name: string; reply_count: number;
  version: string; audit_status: 'pending' | 'approved' | 'rejected' | 'hidden'; audit_reason: string; like_count: number; liked: boolean;
}
export interface Page<T> { items: T[]; next_cursor: string; has_more: boolean; }
export interface CommentPage extends Page<ContentComment> { truncated?: boolean; }
export interface CommentReview { review_id: string; actor_id: string; version: string; action: string; reason: string; created_at: string; }
export interface CommentReport { report_id: string; comment_id: string; user_id: string; reason: string; status: string; resolution: string; resolved_by: string; resolved_at: string | null; created_at: string; content: string; comment_version: string; audit_status: string; }

export interface PostImage { image_id: string; url: string; }
export interface Post {
  post_id: string; owner_id: string; content: string; status: 'draft' | 'published' | 'hidden';
  version: string; published_at: string | null; created_at: string; updated_at: string; images: PostImage[];
}
export interface PostPage { items: Post[]; next_cursor: string; has_more: boolean; }
export interface FollowingFeedItem {
  event_id: string; type: 'video.published' | 'post.published' | 'live.started'; published_at: string;
  live?: { session_id: string; room_id: number; title: string; status: 'live' | 'ended' };
  author: { user_id: string; user_name: string; avatar_url: string };
  video?: { video_id: string; title: string; cover_url: string; duration_ms: number };
  post?: Post;
}
export interface FollowingFeedPage { items: FollowingFeedItem[]; next_cursor: string; has_more: boolean; }

export interface PublicUser {
  user_id: string;
  user_name: string;
  avatar_url: string;
  bio: string;
  follower_count: number;
  following_count: number;
  video_count: number;
}
export interface FollowState { following: boolean; follower_count: number; }
export interface FollowUserItem {
  user_id: string;
  user_name: string;
  avatar_url: string;
  bio: string;
}
export interface FollowUserPage {
  items: FollowUserItem[];
  next_cursor: string;
  has_more: boolean;
}

export interface User {
  role: 'user' | 'admin';
  user_id: number;
  user_name: string;
  user_email: string;
  avatar_url?: string;
  bio?: string;
  profile_version?: number;
  created_at: string;
  updated_at: string;
}

export interface Room {
  live_session_id?: string;
  room_id: number;
  room_title: string;
  status: number;
  owner_id: number;
  owner_username?: string;
  created_at?: string;
  updated_at?: string;
  start_at?: string | null;
  like_count?: number;
  hot_score?: number;
  praise_count?: number;
  play_url?: string;
  cover_url?: string;
}

export interface DanmakuMessage {
  id?: number;
  message_id: string;
  room_id: number;
  room_seq?: number;
  ack_seq?: number;
  user_id: number;
  user_name: string;
  content: string;
  type: string;
  data?: Record<string, unknown>;
  created_at?: string;
}

export interface HistoryPage { items: DanmakuMessage[]; next_cursor: number; has_more: boolean; }
export interface ReplayPage { items: DanmakuMessage[]; next_seq: number; has_more: boolean; source: string; }
export type ConnectionState = 'connecting' | 'open' | 'recovering' | 'closed' | 'error';


export interface LiveFeedPage {
  items: Room[];
  next_cursor: string;
  has_more: boolean;
}

export interface Video {
  category: string;
  content_version: string;
  submitted_at: string | null;
  video_id: string;
  owner_id: string;
  title: string;
  description: string;
  play_url: string;
  cover_url?: string;
  duration_ms: number;
  process_status: string;
  publish_status: string;
  audit_status: string;
  published_at: string | null;
  created_at: string;
  updated_at: string;
}

export interface VideoPage {
  items: Video[];
  next_cursor: string;
  has_more: boolean;
}

export interface OwnerVideo extends Video { has_media: boolean; audit_reason: string; }
export interface ReviewVideo extends OwnerVideo { owner_username: string; }
export interface ReviewRecord {
  review_id: string; content_version: string; reviewer_id: string;
  reviewer_type: string; trigger_source?: string; risk_level?: string;
  decision: 'approved' | 'rejected' | 'needs_human'; reason: string; created_at: string;
}
export interface ReviewDetail extends ReviewVideo { reviews: ReviewRecord[]; }
export interface ReviewPage { items: ReviewVideo[]; has_more: boolean; next_cursor: string; }
export interface OwnerVideoPage {
  items: OwnerVideo[];
  next_cursor: string;
  has_more: boolean;
}
