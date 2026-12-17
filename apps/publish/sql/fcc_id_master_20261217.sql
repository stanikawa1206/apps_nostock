-- 2026-12-17 無線対応の腕時計の FCC ID マスター（apps/common/fcc_id.py。全アカウント）
-- 列はユーザー合意の5列だけ（status・地域・手動登録画面・その他の列は持たない）。
--   brand      : 正規化したブランド（fcc_id.normalize_brand。CASIO / APPLE / GARMIN 等。大文字）
--   model      : 正規化した型番（fcc_id.normalize_model。大文字・空白なし）。その型番だけで FCC ID が1つに決まるものだけ
--                （Apple・Garmin は認証型番 A2999・A04452 等。CASIO はベース型番のうち一意と証明できたものだけ）
--   fcc_id     : FCC ID（大文字・空白なし。機器の表示どおりのハイフン）
--   source_url : 根拠のURL（https）
--   checked_at : 登録日時（確認した日）。TAKE_ONE_SQL は最大値を見て「保留(FCC ID未確認)」の商品を再確認する
-- brand + model で一意（主キー）。登録は apply_fcc_id_master_20261217.py（既存の行は上書きしない）。
-- 出品のコード（publish_ebay.TAKE_ONE_SQL）がこの表を読むので、コードの反映より先に適用する。
IF OBJECT_ID('mst.fcc_id', 'U') IS NULL
CREATE TABLE mst.fcc_id (
    brand       NVARCHAR(50)  NOT NULL,
    model       NVARCHAR(50)  NOT NULL,
    fcc_id      VARCHAR(30)   NOT NULL,
    source_url  NVARCHAR(500) NOT NULL,
    checked_at  DATETIME2(0)  NOT NULL CONSTRAINT DF_fcc_id_checked_at DEFAULT SYSDATETIME(),
    CONSTRAINT PK_fcc_id PRIMARY KEY (brand, model),
    -- 正規化済みの値だけ（大文字・空白なし。照合は大文字小文字を区別する BIN2 で確かめる）
    CONSTRAINT CK_fcc_id_brand CHECK (brand <> N'' AND brand COLLATE Latin1_General_BIN2 = UPPER(brand) COLLATE Latin1_General_BIN2
                                      AND brand NOT LIKE N'% %'),
    CONSTRAINT CK_fcc_id_model CHECK (model <> N'' AND model COLLATE Latin1_General_BIN2 = UPPER(model) COLLATE Latin1_General_BIN2
                                      AND model NOT LIKE N'% %'),
    CONSTRAINT CK_fcc_id_fcc_id CHECK (LEN(fcc_id) >= 4 AND fcc_id COLLATE Latin1_General_BIN2 = UPPER(fcc_id) COLLATE Latin1_General_BIN2
                                       AND fcc_id NOT LIKE '% %'),
    CONSTRAINT CK_fcc_id_source_url CHECK (source_url LIKE N'https://_%')
);
GO
