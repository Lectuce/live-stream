import { sites } from '@openai/sites-vite-plugin';
import tailwindcss from '@tailwindcss/postcss';
import fs from 'node:fs';
import { spawn } from 'node:child_process';
import { join } from 'node:path';
import vinext from 'vinext';
import { defineConfig, loadEnv, type ProxyOptions } from 'vite';
import hostingConfig from './.openai/hosting.json';

// 解析 VS Code 的 code.cmd 路径（Windows 上 spawn 不能直接执行 code）。
function resolveCodeCommand(): string {
  const candidates = [
    join(process.env.LOCALAPPDATA ?? '', 'Programs', 'Microsoft VS Code', 'bin', 'code.cmd'),
    'D:\\Microsoft VS Code\\bin\\code.cmd',
    'C:\\Program Files\\Microsoft VS Code\\bin\\code.cmd',
    'C:\\Program Files (x86)\\Microsoft VS Code\\bin\\code.cmd',
  ];

  return candidates.find((candidate) => candidate && fs.existsSync(candidate)) ?? 'code.cmd';
}

// 根据路由路径映射到 app 目录下对应的页面文件，例如：
// /live -> app/live/page.tsx；/rooms/123 -> app/rooms/[id]/page.tsx
function resolveRouteToFile(routePath: string): string | null {
  const normalized = routePath.split('?')[0].split('#')[0];
  const segments = normalized.split('/').filter(Boolean);
  const candidates: string[][] = [
    ['app', ...segments, 'page.tsx'],
    ['app', ...segments, 'page.ts'],
  ];

  for (let i = segments.length - 1; i >= 0; i--) {
    const dynamicSegments = [...segments];
    dynamicSegments[i] = `[${dynamicSegments[i]}]`;
    candidates.push(['app', ...dynamicSegments, 'page.tsx']);
  }

  for (const candidate of candidates) {
    const fullPath = join(process.cwd(), ...candidate);
    if (fs.existsSync(fullPath)) {
      return fullPath;
    }
  }

  return null;
}

const SITE_CREATOR_PLACEHOLDER_DATABASE_ID =
  '00000000-0000-4000-8000-000000000000';

const { d1, r2 } = hostingConfig;

// macOS Seatbelt 会阻止 FSEvents，因此 Codex 预览需要通过轮询实现热更新。
const isCodexSeatbeltSandbox = process.env.CODEX_SANDBOX === 'seatbelt';

const localBindingConfig = {
  main: 'vinext/server/fetch-handler',
  compatibility_flags: ['nodejs_compat'],
  d1_databases: d1
    ? [
        {
          binding: d1,
          database_name: 'site-creator-d1',
          database_id: SITE_CREATOR_PLACEHOLDER_DATABASE_ID,
        },
      ]
    : [],
  r2_buckets: r2
    ? [
        {
          binding: r2,
          bucket_name: 'site-creator-r2',
        },
      ]
    : [],
};

export default defineConfig(async ({ mode }) => {
  // 将 Wrangler 和 Miniflare 状态保留在项目目录内。这些是非敏感的工具设置；
  // 应用环境变量应存放在被忽略的 `.env*` 文件中。
  process.env.WRANGLER_WRITE_LOGS ??= 'false';
  process.env.WRANGLER_LOG_PATH ??= '.wrangler/logs';
  process.env.MINIFLARE_REGISTRY_PATH ??= '.wrangler/registry';

  // 导入 Cloudflare 插件时，Wrangler 会记录当时的日志路径。
  const { cloudflare } = await import('@cloudflare/vite-plugin');

  // 除非显式调用 loadEnv，否则 Vite 会在配置求值后才加载 .env 文件。
  // 在此读取这些文件，避免 `.env.local` 中配置的远程后端被静默回退为
  // 前端机器上的 127.0.0.1:9000。
  const env = loadEnv(mode, process.cwd(), 'LIVE_STREAM_');
  const backendTarget = process.env.LIVE_STREAM_BACKEND_URL || env.LIVE_STREAM_BACKEND_URL || 'http://127.0.0.1:9000';
  const websocketOrigin = process.env.LIVE_STREAM_WEBSOCKET_ORIGIN || env.LIVE_STREAM_WEBSOCKET_ORIGIN || 'http://localhost:3000';
  const apiProxy: ProxyOptions = {
    target: backendTarget,
    changeOrigin: true,
    ws: true,
    configure(proxy) {
      // 浏览器与这个可信的同源开发代理通信。
      // 将转发的 WebSocket Origin 规范化为 Go 服务端明确允许的值，
      // 不受 localhost、127 或局域网 URL 的影响。
      proxy.on('proxyReqWs', (proxyRequest) => {
        proxyRequest.setHeader('Origin', websocketOrigin);
      });
    },
  };

  return {
    css: { postcss: { plugins: [tailwindcss()] } },
    server: {
      ...(isCodexSeatbeltSandbox ? { watch: { useFsEvents: false, usePolling: true } } : {}),
      proxy: {
        '/api': apiProxy,
      },
    },
    plugins: [
      vinext(),
      sites(),
      {
        name: 'auto-open-route-file',
        configureServer(server) {
          server.middlewares.use('/__open-route', (req, res) => {
            try {
              const url = new URL(req.url ?? '', 'http://localhost');
              const routePath = url.searchParams.get('path') || '/';
              const filePath = resolveRouteToFile(routePath);

              if (filePath) {
                const child = spawn(`"${resolveCodeCommand()}"`, [filePath], {
                  stdio: 'ignore',
                  shell: true,
                });
                child.on('error', () => {
                  // 找不到 VS Code 时静默处理，避免拖垮开发服务器
                });
                child.unref();
              }

              res.setHeader('Content-Type', 'application/json');
              res.end(JSON.stringify({ ok: true, path: routePath, file: filePath }));
            } catch (error) {
              res.statusCode = 500;
              res.end(JSON.stringify({ ok: false, error: String(error) }));
            }
          });
        },
      },
      cloudflare({
        viteEnvironment: { name: 'rsc', childEnvironments: ['ssr'] },
        config: localBindingConfig,
      }),
    ],
  };
});
