"""Penguin local JSON-RPC v1/v2. Methods require named parameters and a response ID.

input.submit and task.submit use durable per-session request IDs. Other mutations can opt into
connection-local replay with request_id. Notifications never authorize mutations.
"""
import asyncio
from dataclasses import asdict, replace
from hashlib import sha256
import json
import sqlite3
from uuid import uuid4

from services import SnapshotRequired
from session_runtime import SubmissionConflict

VERSION = 2
MAX_FRAME = 1024 * 1024
MAX_RESULT = 4 * MAX_FRAME
MAX_SUBSCRIPTIONS = 16
MAX_RECEIPTS = 4096
V2_METHODS = {
    'activity.list': ('', ''),
    'session.thread': ('session', 'limit'),
    'input.resume': ('session batch_id', ''),
    'input.receipt': ('session request_id', ''),
    'input.queue': ('session', 'offset limit'),
    'run.activity': ('session run_id', ''),
    'run.chain': ('session run_id', 'offset limit'),
    'run.controls': ('session run_id', ''),
    'question.pending': ('session run_id', ''),
    'question.answer': ('session run_id code text', 'change'),
    'events.list': ('session', 'cursor'),
}
MUTATIONS = {'input.resume', 'question.answer', 'session.create', 'session.switch', 'task.pause', 'task.resume', 'task.cancel',
             'approval.resolve', 'delivery.ack', 'input.withdraw', 'run.pause', 'run.resume',
             'run.cancel', 'run.retry', 'run.decide', 'run.background'}
# Required and optional fields. No attribute lookup from untrusted method names.
METHODS = {
    **V2_METHODS,
    'initialize': ('protocol_version', ''),
    'shutdown': ('', ''),
    'runtime.status': ('', ''),
    'runtime.snapshot': ('session', 'offset'),
    'session.list': ('', ''),
    'session.create': ('', 'name'),
    'session.switch': ('session', ''),
    'session.history': ('session', 'limit'),
    'input.submit': ('session text request_id', 'mode expected_run_id'),
    'input.withdraw': ('session input_id', 'whole_batch'),
    'run.get': ('session run_id', ''),
    'run.pause': ('session run_id', ''),
    'run.resume': ('session run_id', ''),
    'run.cancel': ('session run_id', ''),
    'run.retry': ('session run_id', ''),
    'run.decide': ('session run_id code allow', ''),
    'run.background': ('session text', ''),
    'run.result': ('session run_id', ''),
    'task.submit': ('session text request_id', 'mode'),
    'task.get': ('session task_id', ''),
    'task.pause': ('session task_id', ''),
    'task.resume': ('session task_id', ''),
    'task.cancel': ('session task_id', ''),
    'approval.pending': ('session', ''),
    'approval.resolve': ('session task_id run_id code allow', ''),
    'delivery.ack': ('session delivery_id', ''),
    'events.subscribe': ('session cursor', ''),
    'events.unsubscribe': ('subscription_id', ''),
}


class Fault(Exception):
    def __init__(self, code, message):
        self.code, self.message = code, message


def error(uid, code, message):
    return dict(jsonrpc='2.0', id=uid, error=dict(code=code, message=message))


def encode(value):
    return json.dumps(value, default=asdict, ensure_ascii=False, allow_nan=False,
                      separators=(',', ':')).encode('utf-8')


def unique(pairs):
    obj = dict(pairs)
    if len(obj) != len(pairs):
        raise ValueError
    return obj


def invalid_number(_):
    raise ValueError


def validate(method, params):
    required, optional = METHODS[method]
    allowed = set((required + ' ' + optional).split())
    if method in MUTATIONS:
        allowed.add('request_id')
    if not isinstance(params, dict) or not set(required.split()) <= params.keys() <= allowed:
        raise Fault(-32602, 'Invalid params')
    for field, value in params.items():
        if field in ('allow', 'whole_batch', 'change'):
            valid = type(value) is bool
        elif field in ('limit', 'offset', 'cursor', 'protocol_version'):
            valid = type(value) is int and 0 <= value <= 2**53 - 1
            if field == 'limit':
                valid = valid and 1 <= value <= 100
        else:
            bound = {'text': 131072, 'session': 1024, 'name': 1024}.get(field, 128)
            valid = isinstance(value, str) and value.strip() and len(value) <= bound
            if valid:
                value.encode('utf-8')
                valid = field == 'text' or value.isprintable()
        if not valid:
            raise Fault(-32602, 'Invalid params')
    if params.get('mode', 'interrupt') not in ('queue', 'interrupt', 'steer'):
        raise Fault(-32602, 'Invalid submission mode')


LEGACY_ONLY = {name for name in METHODS if name.startswith('task.')} | {'approval.resolve'}


class LegacyProtocol:
    """v1 only. A Run and its synthetic task notification have distinct resumable positions."""

    def __init__(self, service):
        self.service = service
        self.boundary = service.legacy_event_boundary()
        self.observed = {}

    def cursor(self, seq):
        return seq + max(0, seq - self.boundary)

    def physical(self, cursor):
        # Between the two notifications, replay the row and skip the first one.
        return cursor - (max(0, cursor - self.boundary) + 1) // 2

    def project(self, event, after):
        data = asdict(event)
        data['task_id'] = data.pop('timeline_id')
        if event.seq <= self.boundary:
            yield data
            return
        seq = self.cursor(event.seq)
        if event.kind == 'run' and event.run_id != event.timeline_id:
            if seq - 1 > after:
                yield dict(data, seq=seq - 1)
            data['kind'] = 'task'
        elif event.kind == 'input':
            data['kind'] = 'task'
        yield dict(data, seq=seq)

    def call(self, method, p):
        s = self.service
        if method == 'approval.resolve':
            return s.resolve_approval(**p)
        if method == 'runtime.snapshot':
            if 'offset' in p:
                raise Fault(-32602, 'Pagination requires protocol v2')
            snap = s.snapshot(**p, legacy=True)
            snap = replace(snap, cursor=self.cursor(snap.cursor))
            if len(encode(snap)) > MAX_RESULT:
                raise Fault(-32007, 'Result too large')
            for item in snap.tasks:
                self.observed[snap.session, item.task_id] = item.run_id
            return snap
        if method == 'task.submit':
            receipt = s.submit(**p)
            # Replaying an old input must never authorize a successor Run.
            _, original = s.input_binding(p['session'], p['request_id'])
            self.observed.setdefault((p['session'], receipt.task_id), original)
            return receipt
        return self._task(method, p['session'], p['task_id'])

    def _task(self, method, session, task_id):
        s = self.service
        key = session, task_id
        item = s.task(*key)
        if method != 'task.get':
            if key not in self.observed or self.observed[key] != item.run_id:
                raise SnapshotRequired
            if item.run_id:
                control = {'task.pause': s.pause_run, 'task.resume': s.resume_run,
                           'task.cancel': s.cancel_run}[method]
                control(key[0], item.run_id)
            elif method == 'task.cancel':
                s.withdraw_batch(*key)
            else:
                raise SnapshotRequired
            item = s.task(*key)
        self.observed[key] = item.run_id
        return item


class Protocol:
    def __init__(self, service, send, *, online):
        self.service = service
        self.send = send
        self.online = online
        self.ready = self.stopping = False
        self.subscriptions = {}
        self.receipts = {}
        self.legacy = None

    async def close(self):
        self.stopping = True
        workers = list(self.subscriptions.values())
        for worker in workers:
            worker.cancel()
        await asyncio.gather(*workers, return_exceptions=True)
        self.subscriptions.clear()

    async def _stream(self, uid, session, cursor):
        try:
            start = self.legacy.physical(cursor) if self.legacy else cursor
            async for event in self.service.watch(session, start, legacy=bool(self.legacy)):
                for item in self.legacy.project(event, cursor) if self.legacy else (event,):
                    await self.send(dict(jsonrpc='2.0', method='events.item',
                                         params=dict(subscription_id=uid, session=session, event=item)))
                    await asyncio.sleep(0)
        except (SnapshotRequired, sqlite3.Error, ValueError):
            await self.send(dict(jsonrpc='2.0', method='events.reset',
                                 params=dict(subscription_id=uid, session=session)))
        finally:
            self.subscriptions.pop(uid, None)

    def _initialize(self, version):
        s = self.service
        if version not in (1, VERSION) or (self.ready and (version == 1) != bool(self.legacy)):
            raise Fault(-32001, 'Unsupported protocol version')
        if not self.ready:
            s.recover()
            s.current_session()
            self.legacy = LegacyProtocol(s) if version == 1 else None
            self.ready = True
        methods = METHODS.keys() - V2_METHODS.keys() if self.legacy else METHODS.keys() - LEGACY_ONLY
        return dict(protocol_version=version, online=self.online, methods=sorted(methods),
                    max_frame=MAX_FRAME, max_result=MAX_RESULT)

    def _subscription(self, method, p):
        s = self.service
        if method == 'events.subscribe':
            if len(self.subscriptions) >= MAX_SUBSCRIPTIONS:
                raise Fault(-32006, 'Subscription limit reached')
            start = self.legacy.physical(p['cursor']) if self.legacy else p['cursor']
            if self.legacy and p['cursor'] > self.legacy.cursor(s.event_cursor()):
                raise SnapshotRequired
            s.events_after(p['session'], start, legacy=bool(self.legacy))
            uid = uuid4().hex
            self.subscriptions[uid] = asyncio.create_task(self._stream(uid, **p))
            return dict(subscription_id=uid)
        if method == 'events.unsubscribe':
            worker = self.subscriptions.pop(p['subscription_id'], None)
            if worker:
                worker.cancel()
            return bool(worker)

    def _run(self, method, p):
        s = self.service
        if method in ('run.pause', 'run.cancel', 'run.resume', 'run.retry'):
            control = {'run.pause': s.pause_run, 'run.cancel': s.cancel_run,
                       'run.resume': s.resume_run, 'run.retry': s.retry_run}[method]
            uid = control(**p)
            return s.run(p['session'], uid or p['run_id'])
        if method == 'run.background':
            return s.run(p['session'], s.start_background(**p))
        if method == 'run.result':
            status, answer = s.background_result(**p)
            return dict(status=status, answer=answer)

    def call(self, method, p):
        s = self.service
        if method == 'initialize':
            return self._initialize(p['protocol_version'])
        if not self.ready or self.stopping:
            raise Fault(-32002, 'Runtime not ready')
        if self.legacy and method in V2_METHODS:
            raise Fault(-32601, 'Method not found')
        if method == 'shutdown':
            self.stopping = True
            return None
        if method == 'runtime.status':
            return dict(online=self.online, subscriptions=len(self.subscriptions))
        if method == 'session.list':
            return dict(current=s.current_session(), sessions=s.list_sessions())
        if method in ('events.subscribe', 'events.unsubscribe'):
            return self._subscription(method, p)
        if method in LEGACY_ONLY or method == 'runtime.snapshot' and self.legacy:
            if not self.legacy:
                raise Fault(-32601, 'Method not found')
            return self.legacy.call(method, p)
        if method in ('run.pause', 'run.cancel', 'run.resume', 'run.retry', 'run.background', 'run.result'):
            return self._run(method, p)
        return self._service_call(method, p)

    def _service_call(self, method, p):
        s = self.service
        if method == 'session.switch':
            return s.switch_session(p['session'])
        if method == 'approval.pending':
            return s.pending_approval(**p, legacy=bool(self.legacy))
        operations = {
            'session.thread': s.thread,
            'input.resume': s.resume_input, 'input.receipt': s.input_receipt,
            'activity.list': s.activity_list,
            'run.activity': s.activity,
            'input.queue': s.input_queue, 'run.chain': s.run_chain, 'run.controls': s.run_controls,
            'question.pending': s.question, 'question.answer': s.answer_question,
            'events.list': s.event_page,
            'runtime.snapshot': s.snapshot,
            'session.create': s.create_session, 'session.history': s.history,
            'input.submit': s.submit_input, 'input.withdraw': s.withdraw_input,
            'run.get': s.run, 'run.decide': s.decide,
            'delivery.ack': s.acknowledge,
        }
        return operations[method](**p)

    def dispatch(self, method, p):
        if self.stopping:
            raise Fault(-32002, 'Runtime stopping')
        if method not in METHODS:
            raise Fault(-32601, 'Method not found')
        validate(method, p)
        if method not in MUTATIONS or 'request_id' not in p:
            return self.call(method, p)
        key = p.pop('request_id')
        digest = sha256(encode([method, sorted(p.items())])).digest()
        if key in self.receipts:
            previous, result = self.receipts[key]
            if previous != digest:
                raise SubmissionConflict
            return result
        if len(self.receipts) >= MAX_RECEIPTS:
            raise Fault(-32006, 'Receipt limit reached')
        result = self.call(method, p)
        self.receipts[key] = digest, result
        return result

    def request(self, obj):
        if not isinstance(obj, dict) or obj.get('jsonrpc') != '2.0' or not isinstance(obj.get('method'), str):
            return error(None, -32600, 'Invalid Request')
        if 'id' not in obj:
            return None
        uid = obj['id']
        if uid is not None and not (type(uid) is int and abs(uid) < 2**53 or
                                    isinstance(uid, str) and uid.isprintable() and len(uid) <= 128):
            return error(None, -32600, 'Invalid Request')
        try:
            result = self.dispatch(obj['method'], obj.get('params', {}))
            return dict(jsonrpc='2.0', id=uid, result=result)
        except Fault as exc:
            return error(uid, exc.code, exc.message)
        except UnicodeError:
            return error(uid, -32602, 'Invalid params')
        except SubmissionConflict:
            return error(uid, -32003, 'Request ID conflict')
        except SnapshotRequired:
            return error(uid, -32004, 'Fresh snapshot required')
        except (ValueError, PermissionError):
            return error(uid, -32005, 'Operation rejected')
        except Exception:
            return error(uid, -32603, 'Internal error')

    def frame(self, line):
        try:
            obj = json.loads(line.decode('utf-8'), object_pairs_hook=unique, parse_constant=invalid_number)
        except (ValueError, RecursionError):
            return error(None, -32700, 'Parse error')
        if isinstance(obj, list):
            if not 1 <= len(obj) <= 32:
                return error(None, -32600, 'Invalid batch')
            return [reply for item in obj if (reply := self.request(item)) is not None] or None
        return self.request(obj)
