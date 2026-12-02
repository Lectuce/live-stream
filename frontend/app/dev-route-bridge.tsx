'use client';

import { usePathname } from 'next/navigation';
import { useEffect } from 'react';

export function DevRouteBridge() {
  const pathname = usePathname();

  useEffect(() => {
    if (process.env.NODE_ENV !== 'development') {
      return;
    }

    fetch(`/__open-route?path=${encodeURIComponent(pathname)}`).catch(() => {
      // 开发桥接不可用时静默忽略，不影响页面本身
    });
  }, [pathname]);

  return null;
}
