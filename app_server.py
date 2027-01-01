"""Local Penguin host. One stdio connection per process, one trusted workspace."""
import argparse
import asyncio
from contextlib import closing
import logging
import os
from pathlib import Path
import signal
import sys

from agent import SessionManager
from app_protocol import MAX_FRAME, MAX_RESULT, Protocol, encode, error
from application import ModelProfile, RuntimeConfig, build_agent
from provider import configuration
from services import LocalService
from run_manager import RunManager
from workspace import Workspace


class Output(asyncio.streams.FlowControlMixin):
    def __init__(self, disconnected):
        super().__init__()
        self.disconnected = disconnected
        self.closed = asyncio.Event()

    def connection_lost(self, exc):
        super().connection_lost(exc)
        self.closed.set()
        self.disconnected.set()


async def serve(options, output, *, model_factory=None, desktop=False, workspace_tools=False):
    loop = asyncio.get_running_loop()
    disconnected = asyncio.Event()
    reader = asyncio.StreamReader(limit=MAX_FRAME)
    incoming, _ = await loop.connect_read_pipe(lambda: asyncio.StreamReaderProtocol(reader), sys.stdin.buffer)
    outgoing, protocol = await loop.connect_write_pipe(lambda: Output(disconnected), output)
    writer = asyncio.StreamWriter(outgoing, protocol, None, loop)
    lock = asyncio.Lock()

    async def send(message):
        data = encode(message)
        if len(data) > MAX_RESULT:
            # A rejected batch must not authorize a successor that was never shown.
            if rpc.legacy:
                rpc.legacy.observed.clear()
            def too_large(item):
                return error(item.get('id'), -32007, 'Result too large')
            data = encode([too_large(m) for m in message] if isinstance(message, list) else too_large(message))
        async with lock:
            if disconnected.is_set():
                return
            writer.write(data + b'\n')
            try:
                await asyncio.wait_for(writer.drain(), 5)
            except (OSError, asyncio.TimeoutError):
                disconnected.set()

    for sig in (signal.SIGINT, signal.SIGTERM):
        loop.add_signal_handler(sig, disconnected.set)
    try:
        ws = Workspace(options.workspace)
        files = ('find_files', 'read_file', 'search_text', 'create_file', 'edit_file') if (
            desktop and workspace_tools and options.online) else ()
        config = RuntimeConfig(profile=ModelProfile.configured(), reviewed=tuple(options.require_approval) + files,
                               allowed=('create_file', 'edit_file') if files else (),
                               workflow=options.workflow or bool(files), memory=not desktop, skills=not desktop)
        sessions = SessionManager(options.database, ws)
        with closing(sessions.db):
            agent = build_agent(sessions, ws, config, [], lambda _: None, model_factory=model_factory)
            if desktop:
                # Explicitly scoped to the chat client. No implicit tool or workspace grants.
                from functools import partial
                from runtime import CURRENT_RUN

                def preview(parts):
                    run = CURRENT_RUN.get()
                    if run and run.key == run.context_key and run.phase in ('THINKING', 'FINALIZING'):
                        run.public_parts = parts

                registry = agent.loop.execute
                enabled = {*files, 'ask_user', 'update_plan'} if files else set()
                registry.revoked.update(registry.entries.keys() - enabled)
                agent.loop.model = partial(agent.loop.model, preview=preview)
            # Events signal pending approvals. Replies stay pending until delivery.ack.
            manager = RunManager(agent, lambda *_: True, auto_deliver=False)
            service = LocalService(manager, online=options.online)
            rpc = Protocol(service, send, online=options.online)

            async def read_requests():
                while not disconnected.is_set():
                    try:
                        line = await reader.readline()
                    except ValueError:
                        await send(error(None, -32600, 'Frame too large'))
                        return
                    if not line:
                        return
                    if not line.endswith(b'\n'):
                        await send(error(None, -32700, 'Truncated frame'))
                        return
                    reply = rpc.frame(line)
                    if rpc.stopping:
                        return reply
                    if reply is not None:
                        await send(reply)
                    await asyncio.sleep(0)

            requests = asyncio.create_task(read_requests())
            lost = asyncio.create_task(disconnected.wait())
            try:
                await asyncio.wait([requests, lost], return_when=asyncio.FIRST_COMPLETED)
            finally:
                for worker in (requests, lost):
                    worker.cancel()
                await asyncio.gather(requests, lost, return_exceptions=True)
                await rpc.close()
                await manager.close()
            if not requests.cancelled() and requests.result() is not None:
                await send(requests.result())
    finally:
        incoming.close()
        writer.close()
        try:
            await asyncio.wait_for(protocol.closed.wait(), 2)
        except asyncio.TimeoutError:
            outgoing.abort()


def main(*, model_factory=None, desktop=False, workspace_tools=False):
    parser = argparse.ArgumentParser(description='Penguin local JSON-RPC server (stdio pipes)')
    parser.add_argument('--workspace', required=True)
    parser.add_argument('--database', type=Path, default=Path(__file__).resolve().with_name('.sessions.sqlite3'))
    parser.add_argument('--workflow', action='store_true')
    parser.add_argument('--online', action='store_true')
    parser.add_argument('--require-approval', action='append', default=[])
    options = parser.parse_args()
    # Reserve the inherited pipe exclusively for framed output, including native writes.
    with os.fdopen(os.dup(1), 'wb', buffering=0) as output, open(os.devnull, 'wb') as sink:
        os.dup2(sink.fileno(), 1)
        logging.disable(logging.CRITICAL)
        try:
            if options.online and model_factory is None:
                configuration()
            asyncio.run(serve(options, output, model_factory=model_factory, desktop=desktop, workspace_tools=workspace_tools))
        except Exception as exc:
            print(f'Penguin server stopped ({type(exc).__name__})', file=sys.stderr)
            return 1
    return 0


if __name__ == '__main__':
    sys.exit(main())
