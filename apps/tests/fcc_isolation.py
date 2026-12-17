# -*- coding: utf-8 -*-
"""
FCC ID のテストの隔離（2026-12-17）。テストのモジュールの setUpModule で start()、tearDownModule で stop()。

テストの中から次のことが起きたら、その場で例外にして記録する（実通信・本番 DB・API・出品を起こさない）:
  - ソケットの接続（socket.socket.connect / connect_ex / socket.create_connection）… HTTP・SQL Server・eBay・OpenAI のすべて
  - pyodbc.connect（SQL Server。以前の試験 DB の事故の再発防止）
  - requests の実送信（requests.sessions.Session.request）
  - OpenAI のクライアントの作成（apps.common.utils.get_openai_client）
環境変数も接続できない値にする（DB_SERVER=127.0.0.1,1 等。OPENAI_API_KEY はダミー。FCC_VISION=0・FCC_AUTO_LOOKUP=0）。

mock.patch ではなく属性を直接置き換える（テストの mock.patch.stopall() で隔離が外れないように。
2026-12-17 に stopall で外れ、自己確認のテストが実際に外部へ TCP 接続した事故の再発防止）。
tearDownModule で blocked() が空であることを確かめる（モックの漏れで実接続しようとした形跡が無いこと）。
"""
import os
import socket

_saved = []        # (対象, 属性名, 元の値)
_env_saved = None
_blocked = []

ENV = {"DB_SERVER": "127.0.0.1,1", "DB_NAME": "isolated_test_no_db", "DB_USER": "x", "DB_PASS": "x",
       "OPENAI_API_KEY": "dummy-not-a-key", "FCC_VISION": "0", "FCC_AUTO_LOOKUP": "0",
       "HTTP_PROXY": "http://127.0.0.1:9", "HTTPS_PROXY": "http://127.0.0.1:9", "NO_PROXY": "",
       # ebay_api の import に必要な値（ダミー。実際の認証情報は使わない。送信先も自分の PC の閉じたポート）
       "EBAY_CLIENT_ID": "dummy", "EBAY_CLIENT_SECRET": "dummy", "EBAY_TOKEN_URL": "http://127.0.0.1:9/token",
       "EBAY_TRADING_ENDPOINT": "http://127.0.0.1:9/trading"}


def apply_env():
    """import の前に環境変数だけ先に設定する（実行用スクリプトから。.env があっても上書き）。"""
    os.environ.update(ENV)


class IsolationViolation(AssertionError):
    pass


def _deny(name):
    def f(*a, **k):
        _blocked.append(name)
        raise IsolationViolation(f"テストの隔離: {name} は禁止")
    return f


def _replace(obj, attr, name):
    _saved.append((obj, attr, getattr(obj, attr)))
    setattr(obj, attr, _deny(name))


_depth = 0   # start の入れ子の数（実行用スクリプトの中でテストのモジュールが start/stop しても外れないように）


def start():
    global _env_saved, _depth
    _depth += 1
    if _saved:
        return
    _env_saved = {k: os.environ.get(k) for k in ENV}
    os.environ.update(ENV)
    _replace(socket.socket, "connect", "socket.connect")
    _replace(socket.socket, "connect_ex", "socket.connect_ex")
    _replace(socket, "create_connection", "socket.create_connection")
    import requests.sessions
    _replace(requests.sessions.Session, "request", "requests")
    try:
        import pyodbc
        _replace(pyodbc, "connect", "pyodbc.connect")
    except ImportError:
        pass
    from apps.common import utils
    _replace(utils, "get_openai_client", "openai")


def stop():
    global _env_saved, _depth
    _depth = max(0, _depth - 1)
    if _depth:
        return
    while _saved:
        obj, attr, orig = _saved.pop()
        setattr(obj, attr, orig)
    if _env_saved is not None:
        for k, v in _env_saved.items():
            if v is None:
                os.environ.pop(k, None)
            else:
                os.environ[k] = v
        _env_saved = None


def active() -> bool:
    return bool(_saved) and getattr(socket, "create_connection").__name__ == "f"


def blocked():
    return list(_blocked)


def truncate(n: int):
    """隔離の自己確認で記録した分（n 件目以降）だけ消す。"""
    del _blocked[n:]
