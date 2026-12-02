import type { Metadata } from 'next';
import './globals.css';
import { AuthProvider } from '@/components/auth-provider';
import { DevRouteBridge } from './dev-route-bridge';

export const metadata: Metadata = {
  title: 'LiveNex · 直播与视频社区平台',
  description: '发现视频与直播，关注创作者，分享弹幕与评论',
};

export default function RootLayout({
  children,
}: Readonly<{
  children: React.ReactNode;
}>) {
  return (
    <html lang="zh-CN" className="dark">
      <body>
        <DevRouteBridge />
        <AuthProvider>{children}</AuthProvider>
      </body>
    </html>
  );
}
