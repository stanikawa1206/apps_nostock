-- ============================================================================
-- dbo.fn_take_one_candidates_base
-- 適用日: 2026-10-14
--
-- ③共通TVF化: 本番 dbo.fn_take_one_candidates の「候補抽出条件（①〜⑧）」部分を
-- そのまま切り出した base TVF。最終的な優先順位（publish_priority）
-- による絞り込みは行わず、条件を満たす候補を全件返す。
--
-- dbo.fn_take_one_candidates（本番）と dbo.vw_take_one_summary（集計ビュー）の
-- 両方がこの base TVF を参照する、唯一の候補抽出ロジック実体。
-- 条件を変更する場合は、ここだけを修正すれば両方に反映される。
--
-- 追記 2026-10-15: 条件⑦-2を追加（ラクマ「NG(購入申請あり)」商品の30日間再
-- チェック抑制）。本日のeBay出品遅延の主因だったラクマの空振りチェックを削減する。
--
-- 追記 2026-11-04: 条件⑥に「保留(素材確認)」を追加（publish_ebay の素材判定で、
-- 本物の規制素材か判断できない商品。手動で確認するまで候補にしない）。
--
-- 追記 2026-11-13: mst.presets_price_ranges を仕入先別（vendor_code・delete_flag 追加）にしたのに
-- 合わせて、価格帯の結合に仕入先と delete_flag=0 を追加。変更前は (preset_group, category_group)
-- だけで結合していた（変更前の定義: fn_take_one_candidates_base_backup_20261113_before_vendor_ranges.sql）。
--
-- 追記 2026-11-16: presets_categories を (category_id, vendor_group) ごとに1行にして結合（ペンのブランド別の行で
-- 候補が重複していた。yahoo_tanikawa2_master_20261116.sql の 5)）。
--
-- 追記 2026-11-17: mst.presets_price_ranges.category_priority を削除したので返さない
-- （drop_category_priority_20261117.sql）。優先度は仕入先の publish_priority だけ。
--
-- 追記 2026-11-19: ⑧の商品状態 NULL を中古扱いにした（ラクマの候補が意図せず約6割減っていた）。
-- 変更前の定義: E:\backup\sqlserver\rakuma_condition_null_20261119\fn_take_one_candidates_base_before.sql
--
-- 追記 2026-12-07: ①に Yahoo!ショッピング（vendor_code YS）を候補にしない条件を追加。YS は在庫取得の試験
-- （川島×スカーフメンズ×turuya783）だけで出品処理が未実装。publish_priority が最小（0）のため、候補に出ると
-- 川島の他の仕入先の候補より先に選ばれてしまう。出品を始めるときにこの条件を外す。
-- 変更前の定義: E:\backup\sqlserver\ys_fetch_trial_20261207\fn_take_one_candidates_base_before.sql
-- ============================================================================

CREATE OR ALTER FUNCTION dbo.fn_take_one_candidates_base
(
    @preset_group NVARCHAR(100)
)
RETURNS TABLE
AS
RETURN
(
    WITH Candidate AS
    (
        SELECT
            v.vendor_item_id,
            v.vendor_name,
            v.price,
            v.shipping_region,
            v.shipping_days,
            v.preset,

            pl.mode,
            pl.default_brand_en,
            pl.category_id_ebay,
            pl.department,
            pl.type_ebay,
            pl.category_group,

            pc.is_collectibles,


            r.low_jpy_target,
            r.high_jpy_target,

            v.item_condition_id,

            CAST(1 AS bit) AS is_ok_logic,
            vd.publish_priority
        FROM trx.vendor_item v
        INNER JOIN mst.presets_lookup pl
            ON pl.preset = v.preset
        INNER JOIN mst.vendors vd
            ON vd.vendor_name = pl.vendor_name
        -- 2026-11-13 価格帯はアカウント×カテゴリーグループ×仕入先ごと（主キー）。仕入先まで
        -- 一致させるので候補は増殖しない。delete_flag=1（新規出品停止・既存出品の在庫管理だけ続ける）
        -- の行からは候補を作らない。
        INNER JOIN mst.presets_price_ranges r
            ON r.preset_group = @preset_group
            AND r.category_group = pl.category_group
            AND r.vendor_code = vd.vendor_code
            AND r.delete_flag = 0
        -- 2026-11-16 presets_categories は (category_id, brand_id, vendor_group) ごとの行で、ペンのボールペン・万年筆は
        -- ブランド別に複数行ある。category_id だけで結合すると候補がその行数だけ重複していた（メルカリのペン72 preset で
        -- 1,260行）。使うのは is_collectibles だけ（同じ category_id・vendor_group の行で値は同じ）なので、
        -- 仕入先の vendor_group の (category_id) ごとに1行にしてから結合する（Yahoo!フリマの追加でも重複しない）。
        INNER JOIN (
            SELECT category_id, vendor_group, CAST(MAX(CAST(is_collectibles AS int)) AS bit) AS is_collectibles
            FROM mst.presets_categories
            GROUP BY category_id, vendor_group
        ) pc
            ON pc.category_id = pl.category_id
            AND pc.vendor_group = vd.vendor_group
        LEFT JOIN mst.seller s
            ON s.seller_id = v.seller_id
        LEFT JOIN mst.category_groups cg
            ON cg.category_group = pl.category_group
        LEFT JOIN (
            -- default_brand_en が presets_brand 側で重複していても候補が増殖しないよう、
            -- 1ブランド名につき1行に集約してから結合する（is_high_risk_brandはOR的にMAXで合成）。
            SELECT
                default_brand_en,
                MAX(CAST(is_high_risk_brand AS INT)) AS is_high_risk_brand,
                MAX(CAST(is_publish_blocked AS INT)) AS is_publish_blocked
            FROM mst.presets_brand
            WHERE default_brand_en IS NOT NULL AND default_brand_en <> N''
            GROUP BY default_brand_en
        ) pb
            ON pb.default_brand_en = pl.default_brand_en

        WHERE

            -- ============================================================
            -- ① 基本条件（処理対象）
            -- ============================================================
            v.processing_at IS NULL
            AND ISNULL(pb.is_publish_blocked, 0) = 0
            -- A方式のブランド未確定商品は日本語商品名も確認。英訳のFossil（化石）には依存しない。
            AND NOT EXISTS (
                SELECT 1 FROM mst.presets_brand banned
                WHERE banned.is_publish_blocked = 1
                  AND NULLIF(pl.default_brand_en,N'') IS NULL
                  AND (CHARINDEX(NULLIF(banned.brand_name_ja,N''), v.title_jp) > 0
                       OR CHARINDEX(NULLIF(banned.default_brand_en,N''), v.title_jp) > 0)
            )
            AND (v.status = N'販売中' OR v.status IS NULL)
            AND ISNULL(v.出品不可flg, 0) = 0
            -- YSの担当と価格帯は上のpresets_price_rangesで決定。店舗条件と同一presetの収集完了を確認。
            AND (
                vd.vendor_code <> 'YS'
                OR (
                    v.vendor_name = vd.vendor_name
                    AND v.item_condition_id BETWEEN 2 AND 4 AND pl.is_active = 1
                    AND s.vendor_name = v.vendor_name
                    AND s.invoice_registration_no LIKE N'T%'
                    AND s.cancel_ratio >= 0 AND s.cancel_ratio < 5
                    AND EXISTS (
                        SELECT 1 FROM trx.scrape_job j
                         WHERE j.job_id > 8365949
                           AND j.job_kind = 'fetch_active_ebay' AND j.status = 'done'
                           AND JSON_VALUE(j.job_payload, '$.ys_search') = 'category'
                           AND JSON_VALUE(j.job_payload, '$.preset') = v.preset
                           AND v.last_checked_at >= j.locked_at
                    )
                )
            )

            -- ============================================================
            -- ② 既に出品済みの商品は除外
            -- ============================================================
            AND NOT EXISTS (
                SELECT 1
                FROM trx.listings l
                WHERE l.vendor_name = v.vendor_name
                  AND l.vendor_item_id = v.vendor_item_id
                  AND l.is_deleted = 0
            )

            -- ============================================================
            -- ③ 商品価格が担当レンジ内
            -- ============================================================
            AND (
                v.price IS NULL
                OR (
                    v.price >= r.low_jpy_target
                    AND v.price <= r.high_jpy_target
                )
            )

            -- ============================================================
            -- ④ セラー品質チェック（閾値は mst.vendors.base_rating_threshold を参照）
            -- ============================================================
            AND ISNULL(s.is_ng, 0) = 0

            AND (
                v.seller_id IS NULL
                OR s.seller_id IS NULL  -- seller_idはあるがmst.sellerに情報が無い（まだ未評価）。NG扱いにせずheavyでの取得に委ねる
                OR (
                    ISNULL(s.rating_count, 0)
                    + ISNULL(DATEDIFF(DAY, s.last_checked_at, SYSDATETIME()), 0) * 0.5
                ) >= vd.base_rating_threshold
            )

            -- ============================================================
            -- ⑤ 商品情報が古すぎない
            -- ============================================================
            AND (
                v.vendor_updated_at IS NULL
                OR v.vendor_updated_at >= DATEADD(DAY, -40, SYSDATETIME())
            )

            -- ============================================================
            -- ⑥ 出品不可判定
            -- ============================================================
            AND ISNULL(v.[出品状況], N'') NOT IN (
                N'NG(GA補色)',
                N'NG(危険素材)',
                N'保留(素材確認)',   -- 2026-11-04 素材判定で判断できない商品（手動確認まで出品しない）
                N'ポリシーNG',
                N'NG(ジャンク疑い)',
                N'NG(バリエーション商品)'
            )
AND NOT (
    ISNULL(v.出品状況, N'') = N'解析失敗'
    AND ISNULL(v.出品状況詳細, N'') = N'no valid images (all <500px or error)'
)


            AND ISNULL(v.shipping_days, N'') NOT IN (
                N'8〜14日で発送',
                N'90日以内で発送'
            )

            -- ============================================================
            -- ⑦ 一時NG商品の再チェック期間
            -- ============================================================
            AND NOT (
                ISNULL(v.[出品状況], N'') IN (
                    N'低需要NG',
                    N'配送条件NG',
                    N'NG(高リスク商品制限)',
                    N'NG(古い更新)'
                )
                AND v.last_checked_at >= DATEADD(MONTH, -1, SYSDATETIME())
            )

            -- ============================================================
            -- ⑦-2 ラクマ「購入申請あり」商品の再チェック抑制（30日間）
            -- 2026-10-15追加。last_checked_atは詳細チェック時に毎回SYSDATETIME()で
            -- 更新されるため、再度NGと確定すればその時点から自動的に30日延長される。
            -- 30日経過すれば本条件がFalseとなり、追加のバッチ処理なしで自動的に
            -- 候補へ戻る。NG(購入申請あり)はpublish_ebay.py側の仕様でラクマ以外には
            -- 付与されないため、メルカリ・メルカリshopsへの影響はない。
            -- 既存の⑦ブロック（DATEADD(MONTH,-1,...)）とは意図的に分離している。
            -- 月単位だと月の日数で28〜31日とブレるため、正確に30日固定とするため。
            -- ============================================================
            AND NOT (
                ISNULL(v.[出品状況], N'') = N'NG(購入申請あり)'
                AND v.last_checked_at >= DATEADD(DAY, -30, SYSDATETIME())
            )

-- ============================================================
-- ⑧ 新規出品制限（危険商品）
-- 新品ルール／ペン・製図用品の新品除外は既存仕様のまま維持。
-- High Riskカテゴリー・ブランドの判定基準および閾値は
-- mst.category_groups.is_high_risk / mst.presets_brand.is_high_risk_brand /
-- mst.vendors.high_risk_rating_threshold を参照する。
-- 2026-11-19 商品状態が NULL の商品は中古として扱う（ISNULL(..., 0)）。以前は NULL で
-- NOT(...) が UNKNOWN になり、評価が閾値未満のセラーの商品が中古でも全部除外されていた
-- （ラクマは一覧で状態が取れず全件 NULL）。新品かどうかは出品直前の詳細確認
-- （publish_ebay.py 4.6: 状態未取得は NG、新品×評価不足は NG(高リスク商品制限)）で必ず判定する。
-- 高リスクブランドは NULL でも中古の分岐で除外、高リスクカテゴリーは状態に関係なく除外のまま。
-- ============================================================
AND NOT (
    s.seller_id IS NOT NULL
    AND (
        (
            (ISNULL(v.item_condition_id, 0) = 1 AND pl.category_group NOT IN (N'ペン', N'製図用品'))
            OR (
                ISNULL(v.item_condition_id, 0) <> 1
                AND ISNULL(pb.is_high_risk_brand, 0) = 1
            )
        )
        AND ISNULL(s.rating_count, 0) < vd.high_risk_rating_threshold

        OR

        (
            ISNULL(cg.is_high_risk, 0) = 1
            AND ISNULL(s.rating_count, 0) < vd.high_risk_rating_threshold
        )
    )
    AND ISNULL(s.allow_new_items, 0) <> 1
    AND s.last_checked_at IS NOT NULL
    AND s.last_checked_at >= DATEADD(DAY, -30, SYSDATETIME())
)    )

    -- ★ 本番fn_take_one_candidatesと異なり、ここでは最終的なpriority絞り込み（publish_priority）を行わない。
    --   全vendor・全categoryの出品可能候補をそのまま返す（集計・分析用途向け）。
    SELECT * FROM Candidate
);
