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

    def pages(self):
        from apps.tests.test_rakuma_item_status import NAME, LD, BUY
        item = mock.Mock(status_code=200, text=NAME + LD + BUY)
        search = mock.Mock(status_code=200, text=(
            '<div class="item-box"><p class="item-box__item-name">'
            '<a class="link_search_title" href="https://item.fril.jp/' + self.ids[0] + '">'
            '<span>時計</span></a></p><p class="item-box__item-price">'
            '<span data-content="1500"></span></p></div>'))
        return [item, item, search, search]

    def test_all_required_and_logged(self):
        with mock.patch.object(g.requests, "get", side_effect=self.pages()) as get, self.assertLogs(g.log, "INFO") as out:
            self.assertTrue(g._probe(self.ids))
        self.assertEqual(len(out.output), 4)
        self.assertIn("transaction=selling", get.call_args_list[2].args[0])
        self.assertIn("transaction=soldout", get.call_args_list[3].args[0])

    def test_403_bad_response_and_empty_results_do_not_hide_other_checks(self):
        for bad in [mock.Mock(status_code=i, text="<html>blocked</html>") for i in (403,404,302,200)] + [g.requests.Timeout()]:
            for i in range(4):
                pages = self.pages()
                pages[i] = bad
                with mock.patch.object(g.requests, "get", side_effect=pages) as get:
                    self.assertFalse(g._probe(self.ids))
                    self.assertEqual(get.call_count, 4)

    def test_invalid_sample_still_checks_both_searches(self):
        with mock.patch.object(g.requests, "get", side_effect=self.pages()[2:]) as get:
            self.assertFalse(g._probe([]))
            self.assertEqual(get.call_count, 2)

    def test_rate_limit_and_outage_stop_all(self):
        for status in (429,503):
            with mock.patch.object(g.requests, "get", return_value=mock.Mock(status_code=status,headers={})) as get, mock.patch.object(g.ro, "record_response") as record:
                self.assertFalse(g._probe(self.ids))
                get.assert_called_once()
                record.assert_called_once()

    def test_search_must_contain_id_name_and_price(self):
        for old, new in [(self.ids[0], "abcd"), ("時計", ""), ("1500", "0")]:
            self.assertEqual(g._valid_count(self.pages()[2].text.replace(old,new), False), 0)
