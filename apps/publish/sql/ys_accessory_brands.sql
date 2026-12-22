-- 配布時のみ。制限なしのブランドに行を追加すると他仕入先が無効になるため、制限済みの8ブランドだけを拡張。
SET XACT_ABORT ON;
BEGIN TRANSACTION;
INSERT INTO mst.brand_category_group_vendors(brand_id,category_group,vendor_name)
SELECT DISTINCT g.brand_id, g.category_group, m.vendor_name
FROM mst.brand_category_groups g
JOIN mst.presets_brand b ON b.brand_id=g.brand_id
JOIN mst.vendor_brand_map m ON m.brand_id=g.brand_id
WHERE g.category_group=N'アクセサリー' AND m.vendor_name=N'Yahoo!ショッピング'
  AND m.vendor_brand_id IN (272,588,913,1056,1213,1219,1715,1968)
  AND m.is_active=1 AND b.is_active=1 AND b.is_publish_blocked=0
  AND EXISTS (SELECT 1 FROM mst.brand_category_group_vendors x
              WHERE x.brand_id=g.brand_id AND x.category_group=g.category_group)
  AND NOT EXISTS (SELECT 1 FROM mst.brand_category_group_vendors x
              WHERE x.brand_id=g.brand_id AND x.category_group=g.category_group AND x.vendor_name=m.vendor_name);
IF @@ROWCOUNT NOT IN (0,8)
    THROW 51000, N'アクセサリーの仕入先設定が想定と異なります。再確認してください。', 1;
COMMIT;
