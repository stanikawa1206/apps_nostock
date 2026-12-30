from unittest import TestCase, mock
from apps.inventory import rakuma_guard as g


class GuardTest(TestCase):
    def setUp(self):
        self.ids = ["a"*32, "b"*32]
        self.conn = mock.MagicMock()
        self.row = self.conn.cursor.return_value.__enter__.return_value.execute.return_value

    def test_scope(self):
        for stats, expected in [((1, 500), 0), ((3, 4), 0), ((2, 5), 1)]:
            self.row.fetchone.return_value = stats
            with mock.patch.object(g.ro, "_run", return_value=(None, 0, None)) as run:
                self.assertFalse(g.check(self.conn))
                self.assertEqual(run.call_args.args[1][0], expected)

    def test_no_double_probe(self):
        self.row.fetchone.return_value = (2, 50)
        with mock.patch.object(g.ro, "_run", return_value=(22, 0, 30)), mock.patch.object(g, "_probe") as p:
            self.assertTrue(g.check(self.conn))
            p.assert_not_called()

    def test_recovery_race(self):
        self.row.fetchone.return_value = (0, 0)
        for released in (0, 1):
            with mock.patch.object(g.ro, "_run", side_effect=[(22, 1, 30), (released,)]) as run, mock.patch.object(g, "_probe", return_value=True):
                self.assertEqual(g.check(self.conn), not released)
                self.assertEqual(run.call_args.args, (g.RELEASE, (30, 22)))

    def test_stop_on_unavailable_or_invalid_page(self):
        for status in (403, 404, 302, 200):
            with mock.patch.object(g.requests, "get", return_value=mock.Mock(status_code=status, text="<html>blocked</html>")) as get:
                self.assertFalse(g._probe(self.ids))
                self.assertEqual(get.call_count, 1)

    def test_both_items_and_search_required(self):
        sold = mock.Mock(status_code=200, text='<span class="type-modal__contents--button--sold"></span>')
        search = mock.Mock(status_code=200, text='<div class="item-box"><a class="link_search_image" href="https://item.fril.jp/abcd"></a></div>')
        for last, ok in ((sold, False), (search, True)):
            with mock.patch.object(g.requests, "get", side_effect=[sold, sold, last]) as get:
                self.assertEqual(g._probe(self.ids), ok)
                self.assertIn("transaction=soldout", get.call_args.args[0])
