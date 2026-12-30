"""Accessの導入先を検証。実ファイルの作成・DB接続は行わない。"""
from unittest import TestCase, mock, skipUnless
import sys


@skipUnless(sys.platform == "win32", "Access for Windows")
class ExistingAccessTest(TestCase):
    def setUp(self):
        from apps.access.source_methods import build
        self.b = build
        self.app = mock.Mock()
        self.path = mock.Mock()
        self.path.name = "ebay在庫管理.accdb"
        self.path.samefile.return_value = True
        self.table = self.app.CurrentDb.return_value.TableDefs.return_value
        self.table.SourceTableName = "mst.control"
        self.table.Connect = "ODBC;DSN=nostock;Trusted_Connection=No;DATABASE=nostock;"
        self.app.CurrentProject.AllForms = []
        self.create = self.enterContext(mock.patch.object(build, "build"))

    def test_check_only_then_install(self):
        self.b.install(self.app, self.path)
        self.create.assert_not_called()
        self.b.install(self.app, self.path, apply=True)
        self.create.assert_called_once_with(self.app)

    def test_preserve_existing(self):
        self.app.CurrentProject.AllForms = [mock.Mock(Name=self.b.NAME)]
        self.b.install(self.app, self.path, apply=True)
        self.create.assert_not_called()

    def test_reject_other_link(self):
        self.table.Connect = "ODBC;DSN=nostock;DATABASE=FetchDev;"
        with self.assertRaises(ValueError):
            self.b.install(self.app, self.path, apply=True)
        self.create.assert_not_called()

    def test_reject_wrong_or_missing_file(self):
        self.path.name = "ebay在庫管理_dev.accdb"
        with self.assertRaises(ValueError):
            self.b.install(self.app, self.path, apply=True)
        self.path.name = "ebay在庫管理.accdb"
        self.path.is_file.return_value = False
        with self.assertRaises(ValueError):
            self.b.install(self.app, self.path, apply=True)
        self.create.assert_not_called()

    def test_require_control(self):
        self.table.SourceTableName = "other.control"
        with self.assertRaises(ValueError):
            self.b.install(self.app, self.path, apply=True)
        self.create.assert_not_called()
