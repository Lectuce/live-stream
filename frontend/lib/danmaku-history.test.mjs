import assert from 'node:assert/strict';
import test from 'node:test';
import { mergeDanmakuWindow, trimDanmakuWindow } from './danmaku-history.ts';

test('trimDanmakuWindow preserves all items regardless of age when under maxItems', () => {
  const veryOld = {
    id: 1,
    message_id: 'm1',
    room_id: 9,
    room_seq: 1,
    user_id: 1,
    user_name: 'a',
    content: 'hours ago',
    type: 'danma',
    created_at: '2026-01-01T00:00:00.000Z',
  };
  const newer = {
    id: 2,
    message_id: 'm2',
    room_id: 9,
    room_seq: 2,
    user_id: 2,
    user_name: 'b',
    content: 'just now',
    type: 'danma',
    created_at: '2026-12-02T12:00:00.000Z',
  };

  const kept = trimDanmakuWindow([newer, veryOld, newer], 300);
  assert.deepEqual(kept.map((item) => item.message_id), ['m1', 'm2']);
});

test('mergeDanmakuWindow evicts oldest items only when new danmaku overflow maxItems', () => {
  const mk = (n) => ({
    id: n,
    message_id: `m-${n}`,
    room_id: 9,
    room_seq: n,
    user_id: 1,
    user_name: 'a',
    content: `msg ${n}`,
    type: 'danma',
  });
  const merged = mergeDanmakuWindow([mk(1), mk(2), mk(3)], [mk(4), mk(5)], 3);
  assert.deepEqual(merged.map((item) => item.message_id), ['m-3', 'm-4', 'm-5']);
});
