import asyncio
import sqlite3
import unittest
from unittest.mock import AsyncMock

from embeddings import LocalEmbeddings
from memory import MemoryStore


class FakeEncoder(LocalEmbeddings):
    def __init__(self, model='tiny', threshold=0.65):
        super().__init__(model, threshold=threshold)
        self.calls = []

    async def request(self, texts):
        self.calls.append(texts)
        # Return rows out of order. The query shares no tokens with the target.
        return [
            dict(index=i, embedding=[3, 4] if i == 0 else [0, 2] if '地铁' in text else [-1, 0])
            for i, text in reversed(list(enumerate(texts)))
        ]


class Hybrid(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        self.db = sqlite3.connect(':memory:')
        self.addCleanup(self.db.close)
        self.encoder = FakeEncoder()
        self.store = MemoryStore(self.db, 'a', encoder=self.encoder)
        self.trace = []

    def save(self, text):
        return self.store.command('s', '/remember', text).split()[-1]

    async def search(self, question='如何抵达办公室', limit=1000):
        return await self.store.search(question, limit, self.trace.append)

    def indexed(self):
        return {r[0] for r in self.db.execute('SELECT id FROM memory_vectors')}

    async def test_offline_match_beats_default_overflow(self):
        self.store.encoder = None
        self.save('偏好 篇幅=我不喜欢冗长的解释')
        for i in range(5):
            self.save(f'偏好 饮品{i}=茶')
        hits = await self.search('按照我平时喜欢的方式回答')
        self.assertEqual(hits[0].item.topic, '篇幅')
        self.assertIn('相关表达', hits[0].reason)
        self.assertEqual(len(hits), 4)
        self.assertFalse(hits[1].direct)
        self.assertIn('相关表达', self.store.command('s', '/recall', '请长话短说'))

    async def test_rank_threshold_and_budget(self):
        mid = self.save('事实 路线=乘地铁')
        other = self.save('事实 办公室=三楼')
        hits = await self.search()
        self.assertEqual([h.item.id for h in hits], [other, mid])
        self.assertEqual(hits[1].reason, '向量 0.80')
        self.assertFalse(await self.search(limit=1))
        self.encoder.threshold = 0.81
        self.assertEqual([h.item.id for h in await self.search()], [other])
        self.assertFalse(self.store.entries()[0].last_hit)
        self.assertEqual(len(self.encoder.calls[1]), 1)

    async def test_isolation_and_model_change(self):
        self.save('事实 路线=乘地铁')
        MemoryStore(self.db, 'b').command('s', '/remember', '其他工作区')
        self.store.propose('s', [('经验', '候选', '不要发送候选')])
        expired = self.save('过期秘密')
        self.db.execute('UPDATE long_term_memory SET expires=1 WHERE id=?', (expired,))
        self.assertEqual(len(await self.search()), 1)
        self.assertEqual(self.encoder.calls[0][1:], ['路线 乘地铁'])
        self.store = MemoryStore(self.db, 'a', encoder=FakeEncoder())
        await self.search()
        self.assertEqual(len(self.store.encoder.calls[0]), 1)
        self.store.encoder = FakeEncoder('new')
        await self.search()
        self.assertEqual(len(self.store.encoder.calls[0]), 2)

    async def test_version_cache_invalidation_and_merge_rollback(self):
        mid = self.save('事实 路线=乘地铁')
        other = self.save('事实 上班=公交')
        await self.search()
        with self.assertRaises(ValueError):
            self.store.command('s', '/merge', f'{mid} {other} =密码=abc')
        self.assertEqual(self.indexed(), {mid, other})
        new = self.store.command('s', '/update', mid + ' 轮渡').split()[-1]
        self.assertEqual(self.indexed(), {other})
        self.assertFalse(await self.search())
        self.assertEqual(self.encoder.calls[-1][1:], ['路线 轮渡'])
        merged = self.store.command('s', '/merge', f'{new} {other} =乘地铁').split()[-1]
        self.assertFalse(self.indexed())
        await self.search()
        self.assertEqual(self.indexed(), {merged})
        self.store.command('s', '/forget', merged)
        self.assertFalse(self.indexed())

    async def test_revoke_while_waiting(self):
        mid = self.save('事实 路线=乘地铁')

        async def update(texts):
            self.store.command('s', '/update', mid + ' 步行')
            return [dict(index=i, embedding=[1, 0]) for i in range(len(texts))]

        self.encoder.request = update
        self.assertFalse(await self.search('路线'))
        self.assertFalse(self.indexed())

    async def test_malformed_unavailable_timeout_and_cancellation(self):
        mid = self.save('事实 路线=乘地铁')

        for vector in ([0, 0], [1, 2, 3], [True, 1], [float('nan'), 2], ['abc', 2]):
            self.encoder.request = AsyncMock(return_value=[
                dict(index=0, embedding=[1, 2]), dict(index=1, embedding=vector)
            ])
            self.assertEqual((await self.search('路线'))[0].item.id, mid)
            self.assertFalse(self.indexed())

        async def hang(texts):
            await asyncio.Event().wait()

        self.encoder.request = hang
        hits = await self.store.search('路线', 1000, self.trace.append, timeout=0.01)
        self.assertEqual(hits[0].item.id, mid)
        self.assertIn('不可用', self.trace[-1])
        task = asyncio.create_task(self.search())
        await asyncio.sleep(0)
        task.cancel()
        with self.assertRaises(asyncio.CancelledError):
            await task

    async def test_incremental_index_and_top_k(self):
        for i in range(27):
            self.save(f'事实 路线{i}=地铁')
        self.assertEqual(len(await self.search()), 4)
        self.assertEqual(len(self.indexed()), 24)
        self.assertIn('24/27', self.trace[-1])
        self.assertEqual(len(await self.search()), 4)
        self.assertEqual(len(self.indexed()), 27)
        self.assertEqual(len(self.encoder.calls[1]), 4)
