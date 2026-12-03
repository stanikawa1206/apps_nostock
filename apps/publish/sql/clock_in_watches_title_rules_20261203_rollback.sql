-- 2026-12-03 Clock in Watches 対策の title_replace_rules を削除する（clock_in_watches_title_rules_20261203.sql の戻し）
DELETE FROM mst.title_replace_rules
 WHERE category_id_ebay IN (N'31387', N'3937')
   AND pattern IN (N'Radio-Controlled Clock', N'Radio Controlled Clock', N'Radio Wave Clock', N'Electric Wave Clock',
                   N'Radio Clock', N'World Clock', N'Railway Clock', N'Railroad Clock');
