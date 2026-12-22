-- 谷川②と貴文の新規仕入先のみ。M・MS、既存出品、製図用品は維持。
SET NOCOUNT ON;
SET XACT_ABORT ON;
BEGIN TRANSACTION;
DECLARE @ys nvarchar(40)=N'Yahoo!ショッピング', @y nvarchar(40)=N'ＰａｙＰａｙフリマ', @r nvarchar(40)=N'ラクマ';
IF EXISTS (SELECT 1 FROM mst.presets_brand WHERE brand_id=1000005 OR brand_name_ja=N'遊戯王')
 THROW 51000,N'遊戯王ブランドIDを再確認',1;
INSERT mst.presets_brand(brand_id,brand_name_ja,default_brand_en,is_active,is_publish_blocked,is_high_risk_brand)
VALUES(1000005,N'遊戯王',N'Yu-Gi-Oh!',1,0,0);
DECLARE @pens TABLE(id int primary key, bid int, label nvarchar(80));
INSERT @pens VALUES
(1912,2030,N'MONTBLANC（筆記具、時計）'),(10505,2632,N'PILOT（文具）'),(902,2615,N'PARKER'),
(13843,1780,N'Pelikan（筆記具）'),(34791,2631,N'セーラー万年筆'),(289,2616,N'WATERMAN'),
(15531,2621,N'S.T.DUPONT'),(522,707,N'CROSS'),(31766,2620,N'SHEAFFER'),
(44990,18928,N'プラチナ万年筆'),(54175,2280,N'ロットリング'),(52017,2109,N'LAMY'),
(1000003,2617,N'アウロラ（文具）'),(50591,2618,N'Montegrappa'),(43647,1579,N'ファーバーカステル'),
(34953,15771,N'ZEBRA'),(46802,2638,N'ぺんてる');
INSERT mst.vendor_brand_map(brand_id,vendor_name,vendor_brand_id,vendor_brand_name,is_primary,is_active)
 SELECT id,@ys,bid,label,1,1 FROM @pens;
INSERT mst.vendor_brand_map(brand_id,vendor_name,vendor_brand_id,vendor_brand_name,is_primary,is_active) VALUES
(47084,@y,167473,N'ポケモンカードゲーム',1,1),(47084,@ys,67473,N'ポケモンカードゲーム',1,1),
(1000005,@r,5230,N'遊戯王',1,1),(1000005,@y,167476,N'遊戯王OCG',1,1),(1000005,@ys,67476,N'遊戯王OCG',1,1);
-- モンブランの新IDは筆記具用。既存アクセサリーの対象を拡張しない。
INSERT mst.brand_category_group_vendors(brand_id,category_group,vendor_name)
 VALUES(1912,N'アクセサリー',N'ラクマ'),(1912,N'アクセサリー',N'ＰａｙＰａｙフリマ'),(1912,N'アクセサリー',N'メルカリ');
-- 仕入先限定の所属は当該ペンだけYSも許可。その他のカテゴリーの制限は変更しない。
INSERT mst.brand_category_group_vendors(brand_id,category_group,vendor_name)
 SELECT DISTINCT x.brand_id,N'ペン',@ys FROM mst.brand_category_group_vendors x
 WHERE x.category_group=N'ペン' AND x.brand_id IN(289,522,15531,31766,52017,433,809,1326,2186,2945)
 AND NOT EXISTS(SELECT 1 FROM mst.brand_category_group_vendors z WHERE z.category_group=x.category_group AND z.brand_id=x.brand_id AND z.vendor_name=@ys);
DECLARE @camera TABLE(id int,grp nvarchar(40),label nvarchar(50),typ nvarchar(50),eb nvarchar(20));
INSERT @camera VALUES (47735,N'デジカメ',N'デジタル一眼レフ','Digital Single-Lens Reflex','31388'),
 (47734,N'デジカメ',N'ミラーレス一眼','Mirrorless Camera','31388'),
 (19801,N'デジカメ',N'コンパクトデジタルカメラ','Compact Digital Camera','31388'),
 (49429,N'ビデオカメラ',N'ビデオカメラ本体','Camcorders','11724'),(2465,N'レンズ',N'交換レンズ',NULL,'3323');
INSERT mst.presets_categories(category_id,category_name_ja,type_ebay,category_id_ebay,department,brand_id,is_collectibles,vendor_group,is_active)
 SELECT id,label,typ,eb,NULL,0,0,@ys,1 FROM @camera;
INSERT mst.category_group_categories(category_group,category_id,is_brand_dependent,vendor_group)
 SELECT grp,id,0,@ys FROM @camera;
INSERT mst.category_group_categories(category_group,category_id,is_brand_dependent,vendor_group) VALUES
 (N'ペン',68074,1,@ys),(N'ペン',68086,1,@ys),(N'トレカ',823,1,@r),(N'トレカ',2420,1,@y),(N'トレカ',2420,1,@ys);
INSERT mst.presets_categories(category_id,category_name_ja,category_id_ebay,brand_id,is_collectibles,vendor_group,is_active)
 SELECT t.id,t.label,COALESCE(NULLIF(c.category_id_ebay,N''),t.eb),g.brand_id,0,@ys,1
 FROM mst.brand_category_groups g JOIN mst.vendor_brand_map b ON b.brand_id=g.brand_id AND b.vendor_name=@ys AND b.is_active=1
 CROSS JOIN (VALUES(68074,N'ボールペン',47303,N'7279'),(68086,N'万年筆',47315,N'7281')) t(id,label,yid,eb)
 LEFT JOIN mst.presets_categories c ON c.vendor_group=@y AND c.category_id=t.yid AND c.brand_id=g.brand_id
 WHERE g.category_group=N'ペン';
IF @@ROWCOUNT<>52 THROW 51001,N'ペンの件数不一致',1;
INSERT mst.presets_categories(category_id,category_name_ja,category_id_ebay,brand_id,is_collectibles,vendor_group,is_active)
 SELECT id,CASE WHEN u=1 THEN N'遊戯王カード' ELSE N'トレカ' END,'183454',
 CASE WHEN u=1 THEN 1000005 WHEN v=@r THEN 47083 ELSE 47084 END,1,v,1
 FROM (VALUES(823,@r),(2420,@y),(2420,@ys)) a(id,v) CROSS JOIN (VALUES(0),(1)) b(u);
INSERT mst.presets_price_ranges(preset_group,category_group,low_usd_target,high_usd_target,low_jpy_target,high_jpy_target,vendor_code,delete_flag)
 SELECT preset_group,category_group,low_usd_target,high_usd_target,low_jpy_target,high_jpy_target,vc,0
 FROM mst.presets_price_ranges CROSS JOIN (VALUES('R'),('Y'),('YS')) z(vc)
 WHERE vendor_code='M' AND delete_flag=0 AND
 ((preset_group=N'貴文' AND category_group IN(N'トレカ',N'遊戯王カード'))
 OR (preset_group=N'谷川②' AND category_group IN(N'デジカメ',N'ビデオカメラ',N'レンズ',N'ペン') AND vc='YS'));
IF @@ROWCOUNT<>10 THROW 51002,N'価格設定の件数不一致',1;
COMMIT;
