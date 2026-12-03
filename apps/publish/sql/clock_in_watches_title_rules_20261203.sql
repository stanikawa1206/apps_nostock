-- 2026-12-03 Clock in Watches 対策（apps/common/watch_check.py の TITLE_RULES と同じ）
-- 腕時計（31387）・懐中時計（3937）の英語タイトルの Clock の誤訳を直す。他のカテゴリーには適用されない（category_id_ebay 指定）。
-- publish_ebay は起動時に読み込むので、次の出品（3:00）から有効。戻し方: clock_in_watches_title_rules_20261203_rollback.sql
-- 適用順は rule_id の順（Radio-Controlled/Radio Wave/Electric Wave Clock を Radio Clock より先に）
SET XACT_ABORT ON;
BEGIN TRAN;
IF EXISTS (SELECT 1 FROM mst.title_replace_rules WHERE category_id_ebay IN (N'31387', N'3937'))
    THROW 50001, N'31387/3937 のルールが既にあります', 1;
INSERT INTO mst.title_replace_rules (pattern, replacement, category_id_ebay) VALUES
    (N'Radio-Controlled Clock', N'Radio-Controlled Watch', N'31387'),
    (N'Radio-Controlled Clock', N'Radio-Controlled Watch', N'3937'),
    (N'Radio Controlled Clock', N'Radio-Controlled Watch', N'31387'),
    (N'Radio Controlled Clock', N'Radio-Controlled Watch', N'3937'),
    (N'Radio Wave Clock', N'Radio-Controlled Watch', N'31387'),
    (N'Radio Wave Clock', N'Radio-Controlled Watch', N'3937'),
    (N'Electric Wave Clock', N'Radio-Controlled Watch', N'31387'),
    (N'Electric Wave Clock', N'Radio-Controlled Watch', N'3937'),
    (N'Radio Clock', N'Radio-Controlled Watch', N'31387'),
    (N'Radio Clock', N'Radio-Controlled Watch', N'3937'),
    (N'World Clock', N'World Time', N'31387'),
    (N'World Clock', N'World Time', N'3937'),
    (N'Railway Clock', N'Railroad Pocket Watch', N'3937'),
    (N'Railroad Clock', N'Railroad Pocket Watch', N'3937'),
    (N'Railway Clock', N'Railroad Watch', N'31387'),
    (N'Railroad Clock', N'Railroad Watch', N'31387');
SELECT rule_id, pattern, replacement, category_id_ebay FROM mst.title_replace_rules WHERE category_id_ebay IN (N'31387', N'3937') ORDER BY rule_id;
COMMIT;
