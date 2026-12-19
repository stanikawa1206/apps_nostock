-- 2026-12-18 FCC ID マスター（mst.fcc_id）に Apple Watch の認証型番 26 件を追加・根拠補強する（準備のみ。未実行）
--   内訳: 旧マスターの根拠補強 7 件 + 追加予定 19 件（うち A2375 は 2026-12-18 時点で実際に保留中の商品の型番）
--
-- 前提: fcc_id_master_20261217.sql と apply_fcc_id_master_20261217.py（初期 11 行）は適用済み。この SQL はそれらを変えない。
--       表・列は既存の 5 列（brand, model, fcc_id, source_url, checked_at）のまま。新しい表・列は作らない。
-- 根拠: FCC 申請資料で「型番・FCC ID・機器の種別が Apple Watch」と明示されていることを別経路で確認した 25 組と、
--       A2375（独立した認証試験報告書: Apple Inc / Model・HVIN A2375 / FCC ID BCG-A2375 / EUT Watch）の計 26 組。
--       A3325・A3337 は FCC 申請レコードの明示、その他は認証試験文書等（URL は各行の source_url）。
--       Apple A2515 は充電器のため対象外（入れていない）。A1816 の FCC ID は BCG-E3104（型番からは作れない例外）。
-- 表記: brand は fcc_id.normalize_brand の正規形 'APPLE'、model は normalize_model の正規形（大文字・空白なし）、
--       fcc_id は大文字・ハイフンあり（初期データ fcc_id_seed_20261217.csv と同じ）。
--       mst.fcc_id には取得方法（source method）の列は無いので、根拠は source_url だけに入れる（下の evidence は表示用）。
--
-- 動作（1 バッチ・1 トランザクション。SET XACT_ABORT ON・エラー時は全て rollback）:
--   1) 表・5 列・主キー (brand, model) を確認。入力 26 行の書式（APPLE / A + 4 桁 / BCG- / https / 500 文字以内）と
--      入力内の重複（型番・FCC ID）を確認。違えば何も書かずに中止。
--   2) 既存の行を UPDLOCK, HOLDLOCK で読み、各行を分類して一覧を表示:
--        ADD        未登録            → INSERT（WHERE NOT EXISTS で重複防止）
--        REINFORCE  同じ FCC ID・URL が違う → source_url を新しい根拠に更新し checked_at を現在時刻に（FCC ID は変えない）
--        SAME       同じ FCC ID・同じ URL → 何もしない
--        CONFLICT   別の FCC ID が登録済み → 上書きしない。1 件でもあれば全体を中止（apply_fcc_id_master_20261217.py と同じ方針）
--   3) 件数の一致と、登録後の 26 行が入力どおりかを検査。
--   4) @commit = 1 のときだけ COMMIT。既定は 0（dry-run。表示だけして ROLLBACK）。
--
-- 実行: 既定のまま実行すると dry-run。結果を確認後、下の @commit を 1 に書き換えて実行したときだけ確定する。
-- 取り消し（commit 後）: ADD の行は DELETE FROM mst.fcc_id WHERE brand = N'APPLE' AND model IN (...ADD の型番...)、
--   REINFORCE の行は source_url を fcc_id_seed_20261217.csv の URL（https://fccid.io/BCG-A27xx 等）に戻す。
--   commit 前に SELECT * FROM mst.fcc_id の結果を E:\backup\sqlserver\fcc_id_master_20261218\ に保存しておくこと。

SET NOCOUNT ON;
SET XACT_ABORT ON;

DECLARE @commit bit = 0;   -- ★ 0 = dry-run（ROLLBACK）。確定するときだけ 1 に書き換える

DECLARE @src TABLE (
    seq        int           NOT NULL,
    brand      nvarchar(50)  NOT NULL,
    model      nvarchar(50)  NOT NULL,
    fcc_id     varchar(30)   NOT NULL,
    source_url nvarchar(500) NOT NULL,
    evidence   nvarchar(100) NOT NULL,
    PRIMARY KEY (brand, model)
);

INSERT INTO @src (seq, brand, model, fcc_id, source_url, evidence) VALUES
-- 旧マスター（初期データ）の 7 件: 同じ FCC ID なら根拠 URL の補強
( 1, N'APPLE', N'A2722', 'BCG-A2722', N'https://fcc.report/FCC-ID/BCG-A2722/6091040.pdf#page=1', N'旧マスターの根拠補強: 認証試験文書等'),
( 2, N'APPLE', N'A2723', 'BCG-A2723', N'https://fcc.report/FCC-ID/BCG-A2723/6091104.pdf#page=1', N'旧マスターの根拠補強: 認証試験文書等'),
( 3, N'APPLE', N'A2978', 'BCG-A2978', N'https://fccid.io/m/66dca1db95dac10f2b55434d984082deeaae5b864a456582dcdec02683f2a1ce.pdf#page=1', N'旧マスターの根拠補強: 認証試験文書等'),
( 4, N'APPLE', N'A2980', 'BCG-A2980', N'https://fcc.report/FCC-ID/BCG-A2980/6729472.pdf#page=1', N'旧マスターの根拠補強: 認証試験文書等'),
( 5, N'APPLE', N'A2986', 'BCG-A2986', N'https://fcc.report/FCC-ID/BCG-A2986/6734465.pdf#page=1', N'旧マスターの根拠補強: 認証試験文書等'),
( 6, N'APPLE', N'A2997', 'BCG-A2997', N'https://device.report/m/c94612dca8b44885b94102a90d42c1bea0e73a642db9e5a4e36c823d743656e9.pdf#page=1', N'旧マスターの根拠補強: 認証試験文書等'),
( 7, N'APPLE', N'A2999', 'BCG-A2999', N'https://device.report/m/64f3ef586c4b51639d7f8238994b7f393587af4b2ff66b31923fc3554c577f5d.pdf#page=1', N'旧マスターの根拠補強: 認証試験文書等'),
-- 追加候補の 19 件（seq 26 の A2375 を含む）
( 8, N'APPLE', N'A2156', 'BCG-A2156', N'https://device.report/m/e294bcf1e56b04f4354f49df3f44f5c6739190ea750d79ba6980cbdedb18d153.pdf#page=1', N'追加: 認証試験文書等'),
( 9, N'APPLE', N'A2478', 'BCG-A2478', N'https://fcc.report/FCC-ID/BCG-A2478/5408144.pdf#page=1', N'追加: 認証試験文書等'),
(10, N'APPLE', N'A3333', 'BCG-A3333', N'https://device.report/m/8a49df417bdb01d7b109af04e64da37673a7d07513a3413b67fe5b9f298e93f4', N'追加: 認証試験文書等'),
(11, N'APPLE', N'A1891', 'BCG-A1891', N'https://fccid.io/BCG-A1891/RF-Exposure-Info/RF-Exposure-Info-3555643.pdf#page=1', N'追加: 認証試験文書等'),
(12, N'APPLE', N'A2771', 'BCG-A2771', N'https://fcc.report/FCC-ID/BCG-A2771/6065552.pdf#page=1', N'追加: 認証試験文書等'),
(13, N'APPLE', N'A2376', 'BCG-A2376', N'https://fcc.report/FCC-ID/BCG-A2376/4896422.pdf#page=1', N'追加: 認証試験文書等'),
(14, N'APPLE', N'A2770', 'BCG-A2770', N'https://fcc.report/FCC-ID/bcga2770/6063032.pdf#page=1', N'追加: 認証試験文書等'),
(15, N'APPLE', N'A2355', 'BCG-A2355', N'https://fccid.io/m/4ffc68189fce0f3f8d437dc6bd1ee336f785b6828f6936f59faef9ef7bef8248.pdf#page=1', N'追加: 認証試験文書等'),
(16, N'APPLE', N'A2352', 'BCG-A2352', N'https://fccid.io/m/42c30c3f479a978da492453b71c74044be91a45c09fb75ece53a40b9b428ca31.pdf#page=1', N'追加: 認証試験文書等'),
(17, N'APPLE', N'A1978', 'BCG-A1978', N'https://fcc.report/FCC-ID/BCG-A1978/3998357.pdf#page=1', N'追加: 認証試験文書等'),
(18, N'APPLE', N'A2351', 'BCG-A2351', N'https://device.report/m/d6a92a0fa03827b27fcb48efc9d568c37d9dc61c585d7bbfa5b70235cc17d349.pdf#page=1', N'追加: 認証試験文書等'),
(19, N'APPLE', N'A2291', 'BCG-A2291', N'https://fcc.report/FCC-ID/BCG-A2291/4899204.pdf#page=1', N'追加: 認証試験文書等'),
(20, N'APPLE', N'A2473', 'BCG-A2473', N'https://fcc.report/FCC-ID/BCG-A2473/5402752.pdf#page=1', N'追加: 認証試験文書等'),
(21, N'APPLE', N'A2008', 'BCG-A2008', N'https://fcc.report/FCC-ID/BCG-A2008/4000548.pdf#page=1', N'追加: 認証試験文書等'),
(22, N'APPLE', N'A1816', 'BCG-E3104', N'https://device.report/m/941c75d9ee7fe2f2c7faae6771d69889432ec93cdc5be4f8f2d780786e772eb0.pdf#page=1', N'追加: 認証試験文書等（FCC ID は型番と別系統）'),
(23, N'APPLE', N'A3324', 'BCG-A3324', N'https://device.report/m/5f90b013931c7043e1d08d4a44a8480ce965b2bb6733ba10d2010eec85e4e78a', N'追加: 認証試験文書等'),
(24, N'APPLE', N'A3325', 'BCG-A3325', N'https://fccid.io/BCG-A3325', N'追加: FCC 申請レコードの明示'),
(25, N'APPLE', N'A3337', 'BCG-A3337', N'https://fccid.io/bcga3337', N'追加: FCC 申請レコードの明示'),
(26, N'APPLE', N'A2375', 'BCG-A2375', N'https://fcc.report/FCC-ID/BCG-A2375/4895932.pdf#page=1', N'追加: 独立した認証試験報告書（保留中の商品）');

BEGIN TRY
    -- 1) 表・列・主キーの確認（既存スキーマのまま）
    IF OBJECT_ID('mst.fcc_id', 'U') IS NULL
        THROW 50001, N'mst.fcc_id が無い（fcc_id_master_20261217.sql が未適用）。中止。', 1;
    IF (SELECT COUNT(*) FROM sys.columns WHERE object_id = OBJECT_ID('mst.fcc_id')) <> 5
       OR NOT EXISTS (SELECT 1 FROM sys.columns WHERE object_id = OBJECT_ID('mst.fcc_id') AND column_id = 1 AND name = 'brand')
       OR NOT EXISTS (SELECT 1 FROM sys.columns WHERE object_id = OBJECT_ID('mst.fcc_id') AND column_id = 2 AND name = 'model')
       OR NOT EXISTS (SELECT 1 FROM sys.columns WHERE object_id = OBJECT_ID('mst.fcc_id') AND column_id = 3 AND name = 'fcc_id')
       OR NOT EXISTS (SELECT 1 FROM sys.columns WHERE object_id = OBJECT_ID('mst.fcc_id') AND column_id = 4 AND name = 'source_url')
       OR NOT EXISTS (SELECT 1 FROM sys.columns WHERE object_id = OBJECT_ID('mst.fcc_id') AND column_id = 5 AND name = 'checked_at')
        THROW 50002, N'mst.fcc_id の列が想定の 5 列（brand, model, fcc_id, source_url, checked_at）と違う。中止。', 1;
    IF NOT EXISTS (SELECT 1 FROM sys.key_constraints WHERE parent_object_id = OBJECT_ID('mst.fcc_id') AND type = 'PK' AND name = 'PK_fcc_id')
        THROW 50003, N'mst.fcc_id の主キー PK_fcc_id が無い。中止。', 1;

    -- 入力の検査（正規化済みの形だけ。DB には書かない）
    IF (SELECT COUNT(*) FROM @src) <> 26
        THROW 50004, N'入力が 26 行でない。中止。', 1;
    IF EXISTS (SELECT 1 FROM @src
               WHERE brand COLLATE Latin1_General_BIN2 <> N'APPLE'
                  OR model COLLATE Latin1_General_BIN2 NOT LIKE N'A[0-9][0-9][0-9][0-9]'
                  OR LEN(model) <> 5
                  OR fcc_id COLLATE Latin1_General_BIN2 NOT LIKE 'BCG-[A-Z][0-9][0-9][0-9][0-9]'
                  OR LEN(fcc_id) <> 9
                  OR source_url NOT LIKE N'https://_%'
                  OR source_url LIKE N'% %'
                  OR LEN(source_url) > 500)
        THROW 50005, N'入力に正規化済みでない行がある（APPLE / A+4桁 / BCG- / https）。中止。', 1;
    IF EXISTS (SELECT fcc_id FROM @src GROUP BY fcc_id HAVING COUNT(*) > 1)
        THROW 50006, N'入力の中で同じ FCC ID が複数の型番にある。中止。', 1;

    BEGIN TRANSACTION;

    -- 2) 既存の行と突き合わせ（読んだ行・無い行の範囲をロックして、同時の登録と競合しない）
    DECLARE @plan TABLE (
        seq int NOT NULL, brand nvarchar(50) NOT NULL, model nvarchar(50) NOT NULL,
        fcc_id varchar(30) NOT NULL, source_url nvarchar(500) NOT NULL, evidence nvarchar(100) NOT NULL,
        old_fcc_id varchar(30) NULL, old_source_url nvarchar(500) NULL, old_checked_at datetime2(0) NULL,
        action varchar(10) NOT NULL
    );
    INSERT INTO @plan
    SELECT s.seq, s.brand, s.model, s.fcc_id, s.source_url, s.evidence,
           m.fcc_id, m.source_url, m.checked_at,
           CASE WHEN m.model IS NULL THEN 'ADD'
                WHEN m.fcc_id COLLATE Latin1_General_BIN2 <> s.fcc_id COLLATE Latin1_General_BIN2 THEN 'CONFLICT'
                WHEN m.source_url COLLATE Latin1_General_BIN2 = s.source_url COLLATE Latin1_General_BIN2 THEN 'SAME'
                ELSE 'REINFORCE' END
    FROM @src s
    LEFT JOIN mst.fcc_id m WITH (UPDLOCK, HOLDLOCK)
           ON m.brand = s.brand AND m.model = s.model;

    -- 一覧（全 26 行）と件数
    SELECT action, seq, brand, model, fcc_id, old_fcc_id, source_url, old_source_url, old_checked_at, evidence
    FROM @plan ORDER BY CASE action WHEN 'CONFLICT' THEN 0 WHEN 'ADD' THEN 1 WHEN 'REINFORCE' THEN 2 ELSE 3 END, seq;
    SELECT action, COUNT(*) AS n FROM @plan GROUP BY action ORDER BY action;

    DECLARE @n_add int       = (SELECT COUNT(*) FROM @plan WHERE action = 'ADD');
    DECLARE @n_reinforce int = (SELECT COUNT(*) FROM @plan WHERE action = 'REINFORCE');
    DECLARE @n_conflict int  = (SELECT COUNT(*) FROM @plan WHERE action = 'CONFLICT');
    DECLARE @before int      = (SELECT COUNT(*) FROM mst.fcc_id);

    IF @n_conflict > 0
    BEGIN
        -- 別の FCC ID が登録済みの型番は上書きしない。どちらが正しいか人が確かめるまで全体を入れない
        SELECT N'競合（上書きしない）' AS note, brand, model, old_fcc_id AS registered_fcc_id, fcc_id AS proposed_fcc_id,
               old_source_url AS registered_source_url, source_url AS proposed_source_url
        FROM @plan WHERE action = 'CONFLICT' ORDER BY seq;
        THROW 50010, N'既存の行と FCC ID が違う型番がある（上の「競合」の一覧）。上書きせず全体を中止。', 1;
    END

    -- 3a) 根拠補強: 同じ FCC ID の行だけ source_url と checked_at を更新（FCC ID は変えない）
    UPDATE m
       SET m.source_url = p.source_url,
           m.checked_at = SYSDATETIME()
    FROM mst.fcc_id m
    JOIN @plan p ON p.brand = m.brand AND p.model = m.model
    WHERE p.action = 'REINFORCE'
      AND m.fcc_id COLLATE Latin1_General_BIN2 = p.fcc_id COLLATE Latin1_General_BIN2;
    IF @@ROWCOUNT <> @n_reinforce
        THROW 50011, N'根拠補強の更新件数が計画と違う。中止。', 1;

    -- 3b) 追加: 未登録の行だけ（重複防止の NOT EXISTS。主キーでも 1 行に限られる）
    INSERT INTO mst.fcc_id (brand, model, fcc_id, source_url)
    SELECT p.brand, p.model, p.fcc_id, p.source_url
    FROM @plan p
    WHERE p.action = 'ADD'
      AND NOT EXISTS (SELECT 1 FROM mst.fcc_id m WITH (UPDLOCK, HOLDLOCK)
                      WHERE m.brand = p.brand AND m.model = p.model);
    IF @@ROWCOUNT <> @n_add
        THROW 50012, N'追加の件数が計画と違う。中止。', 1;

    -- 4) 検査: 登録後の 26 行が入力どおり・行数の増加が追加件数と同じ
    IF EXISTS (SELECT 1 FROM @src s
               LEFT JOIN mst.fcc_id m ON m.brand = s.brand AND m.model = s.model
               WHERE m.model IS NULL
                  OR m.fcc_id COLLATE Latin1_General_BIN2 <> s.fcc_id COLLATE Latin1_General_BIN2
                  OR m.source_url COLLATE Latin1_General_BIN2 <> s.source_url COLLATE Latin1_General_BIN2)
        THROW 50013, N'登録後の行が入力と一致しない。中止。', 1;
    IF (SELECT COUNT(*) FROM mst.fcc_id) <> @before + @n_add
        THROW 50014, N'登録後の行数が 既存 + 追加 と一致しない。中止。', 1;

    SELECT @before AS rows_before, @n_add AS added, @n_reinforce AS reinforced,
           (SELECT COUNT(*) FROM @plan WHERE action = 'SAME') AS unchanged,
           (SELECT COUNT(*) FROM mst.fcc_id) AS rows_after,
           CASE WHEN @commit = 1 THEN N'COMMIT' ELSE N'dry-run（ROLLBACK）' END AS result;

    IF @commit = 1
        COMMIT TRANSACTION;
    ELSE
        ROLLBACK TRANSACTION;
END TRY
BEGIN CATCH
    IF @@TRANCOUNT > 0
        ROLLBACK TRANSACTION;
    THROW;
END CATCH;
