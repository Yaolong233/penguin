"""Isolate the blocking Feishu SDK event loop. stdin/stdout are private pipes."""

import json
import logging
import os
import sys


def dispatcher(lark, emit):
    def receive(data):
        # Never forward the verification token or the raw event to logs.
        header, event = data.header, data.event
        sender, message = event.sender, event.message
        if message.chat_type != 'p2p' or sender.sender_type != 'user' or message.message_type != 'text':
            return
        emit(
            dict(
                app=header.app_id,
                tenant=header.tenant_key,
                sender_tenant=sender.tenant_key,
                user=sender.sender_id.open_id,
                chat=message.chat_id,
                mid=message.message_id,
                content=message.content,
            )
        )

    return lark.EventDispatcherHandler.builder('', '').register_p2_im_message_receive_v1(receive).build()


class ConnectionStatus(logging.Handler):
    """The SDK logs connection URLs. Emit only fixed, non-sensitive status messages."""

    def emit(self, record):
        if record.getMessage().startswith('connected to '):
            print('飞书长连接已建立。', file=sys.stderr, flush=True)
        elif record.levelno >= logging.ERROR:
            print('飞书连接或事件处理异常，请检查凭证、网络与订阅。', file=sys.stderr, flush=True)


def use_system_network(ws):
    # lark-oapi 1.10 forces proxy=None. In the isolated receiver only,
    # let websockets 15 choose macOS network settings and honor no_proxy.
    original = getattr(ws, '_ws_connect_kwargs', None)
    if original is None:
        return

    def connect_options(*args, **kwargs):
        options = original(*args, **kwargs)
        if options.get('proxy') is None:
            options.pop('proxy', None)
        return options

    ws._ws_connect_kwargs = connect_options


def main():
    pipe = sys.stdout
    sys.stdout = sys.stderr
    import lark_oapi as lark

    from lark_oapi.ws import client as ws

    use_system_network(ws)
    logger = logging.getLogger('Lark')
    logger.handlers[:] = [ConnectionStatus()]
    logger.propagate = False

    def emit(event):
        print(json.dumps(event, ensure_ascii=True), file=pipe, flush=True)
        if sys.stdin.buffer.readline() != b'ok\n':
            raise RuntimeError('event not committed')

    client = lark.ws.Client(
        os.environ['FEISHU_APP_ID'],
        os.environ['FEISHU_APP_SECRET'],
        event_handler=dispatcher(lark, emit),
        log_level=lark.LogLevel.INFO,
    )
    client.start()


if __name__ == '__main__':
    try:
        main()
    except KeyboardInterrupt:
        pass
    except Exception:
        sys.exit('飞书长连接启动失败，请检查应用凭证和网络。')
