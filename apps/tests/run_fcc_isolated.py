# -*- coding: utf-8 -*-
"""
指定したテストを隔離（apps/tests/fcc_isolation.py。ソケット接続・pyodbc.connect・requests・OpenAI を拒否）の中で実行する。
DB を使うテスト（test_take_one_order・各テストの *DbTest 等）は指定しない（隔離で必ず失敗する）。

実行: python -m apps.tests.run_fcc_isolated apps.tests.test_fcc_lookup apps.tests.test_watch_check ...
終了コード: テストが全部成功し、実接続の試みが無い時だけ 0。
"""
import sys
import unittest

from apps.tests import fcc_isolation as iso

iso.apply_env()   # テストのモジュールの import（ebay_api・utils の load_dotenv）より前に接続できない値にする


def main(names):
    iso.start()
    try:
        suite = unittest.defaultTestLoader.loadTestsFromNames(names)
        result = unittest.TextTestRunner(verbosity=1).run(suite)
    finally:
        iso.stop()
    tried = iso.blocked()
    print(f"[ISOLATION] 実接続の試み {len(tried)} 件 {tried[:10]}")
    return 0 if result.wasSuccessful() and not tried else 1


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
