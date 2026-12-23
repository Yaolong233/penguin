"""Opt-in loopback embeddings. Only active, workspace-scoped memory versions are indexed."""

import asyncio
import json
import math
import struct
import time

BATCH = 24
TIMEOUT = 3.0
MAX_DIM = 8192


def unit(values):
    if not isinstance(values, (list, tuple)) or not 2 <= len(values) <= MAX_DIM:
        raise ValueError
    if any(type(n) not in (int, float) or not math.isfinite(n) for n in values):
        raise ValueError
    norm = math.hypot(*values)
    if not norm or not math.isfinite(norm):
        raise ValueError
    return tuple(v / norm for v in values)


class LocalEmbeddings:
    def __init__(self, model, port=11434, threshold=0.65):
        if not model.strip() or not 1 <= port <= 65535 or not 0 < threshold <= 1:
            raise ValueError('请检查向量模型、端口和相似度阈值（大于 0 且不超过 1）')
        self.model = model.strip()
        self.url = f'http://127.0.0.1:{port}/v1/embeddings'
        self.key = json.dumps([self.url, self.model])
        self.threshold = threshold

    async def request(self, texts):
        import aiohttp

        # Never inherit chat credentials, follow redirects or use environment proxies.
        async with aiohttp.ClientSession(trust_env=False) as client:
            async with client.post(
                self.url, json=dict(model=self.model, input=texts), allow_redirects=False
            ) as response:
                if response.status != 200:
                    raise ValueError
                raw = bytearray()
                async for chunk in response.content.iter_chunked(65536):
                    raw.extend(chunk)
                    if len(raw) > 8 * 1024 * 1024:
                        raise ValueError
                return json.loads(raw)['data']

    async def scores(self, store, question, items, timeout, trace):
        if not items or not question.strip() or timeout <= 0:
            return {}
        try:
            return await asyncio.wait_for(self._scores(store, question, items, trace), min(timeout, TIMEOUT))
        except Exception:
            # Do not echo request text or errors from an untrusted provider.
            trace('本机向量检索不可用，已使用本地文字匹配。')
            return {}

    async def _scores(self, store, question, items, trace):
        db, scope = store.db, store.scope
        active = {e.id: e for e in items}
        cached = {}
        for mid, raw in db.execute(
            'SELECT id,vector FROM memory_vectors WHERE scope=? AND provider=?', (scope, self.key)
        ):
            if mid in active and 8 <= len(raw) <= 4 * MAX_DIM and not len(raw) % 4:
                try:
                    cached[mid] = unit(struct.unpack(f'<{len(raw) // 4}f', raw))
                except ValueError:
                    continue
        missing = [e for e in items if e.id not in cached]
        batch = missing[:BATCH]
        texts = [question[:2048], *[f'{e.topic} {e.value}'.strip() for e in batch]]
        rows = await self.request(texts)
        if not isinstance(rows, list) or len(rows) != len(texts):
            raise ValueError
        vectors = {}
        for row in rows:
            i = row['index']
            if type(i) != int or not 0 <= i < len(texts) or i in vectors:
                raise ValueError
            vectors[i] = unit(row['embedding'])
        query = vectors[0]
        dim = len(query)
        if any(len(v) != dim for v in vectors.values()):
            raise ValueError
        # A different dimension under the same model name invalidates the prior index.
        stale = any(len(v) != dim for v in cached.values())
        if stale:
            cached.clear()
        if stale or batch:
            with db:
                if stale:
                    db.execute('DELETE FROM memory_vectors WHERE scope=? AND provider=?', (scope, self.key))
                for i, e in enumerate(batch, 1):
                    cached[e.id] = vectors[i]
                    # A delete, update, or merge can complete while the HTTP call is in flight.
                    db.execute(
                        """INSERT OR REPLACE INTO memory_vectors(scope,provider,id,vector)
                         SELECT scope,?,id,? FROM long_term_memory WHERE scope=? AND id=?
                         AND (expires IS NULL OR expires>?)""",
                        (self.key, struct.pack(f'<{dim}f', *vectors[i]), scope, e.id, time.time()),
                    )
        if len(cached) < len(items):
            trace(f'向量索引已覆盖 {len(cached)}/{len(items)} 条，其余仍参与文字匹配。')
        scores = {}
        for mid, vector in cached.items():
            score = min(1.0, math.fsum(a * b for a, b in zip(query, vector)))
            if score >= self.threshold:
                scores[mid] = score
        return dict(sorted(scores.items(), key=lambda p: p[1], reverse=True)[:4])


def initialize(db):
    db.execute("""CREATE TABLE IF NOT EXISTS memory_vectors(
        scope TEXT NOT NULL,provider TEXT NOT NULL,id TEXT NOT NULL,vector BLOB NOT NULL,
        PRIMARY KEY(scope,provider,id))""")
    db.execute("""CREATE TRIGGER IF NOT EXISTS remove_memory_vectors AFTER DELETE ON long_term_memory
        BEGIN DELETE FROM memory_vectors WHERE scope=OLD.scope AND id=OLD.id; END""")
