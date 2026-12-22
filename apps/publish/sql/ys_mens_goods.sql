-- 川島だけ。全収集・出品端末の更新後に適用し、通常のlookup再生成で有効にする。
-- 既存の財布メンズを直接広げると貴文にも適用されるため、独立した価格行を使う。
SET XACT_ABORT ON;
SET NOCOUNT ON;
DECLARE @g nvarchar(50)=N'革小物メンズ', @ys nvarchar(50)=N'Yahoo!ショッピング';
DECLARE @cats table(id int primary key, label nvarchar(50), kind nvarchar(30));
INSERT @cats VALUES (70807,N'IDカードケース',N'Card Wallet'),(48374,N'名刺入れ',N'Card Wallet'),
                    (70810,N'キーケース',N'Key Case'),(69568,N'小銭入れ',N'Wallet');
BEGIN TRANSACTION;
IF EXISTS (SELECT 1 FROM mst.category_groups WITH (UPDLOCK,HOLDLOCK) WHERE category_group=@g)
 OR EXISTS (SELECT 1 FROM mst.presets_categories WHERE vendor_group=@ys AND category_id IN (SELECT id FROM @cats))
 OR EXISTS (SELECT 1 FROM mst.category_group_categories WHERE vendor_group=@ys AND category_id IN (SELECT id FROM @cats))
 OR EXISTS (SELECT 1 FROM mst.presets_lookup WHERE preset IN (SELECT label+N'menYS' FROM @cats))
 OR EXISTS (SELECT 1 FROM mst.presets_price_ranges WHERE category_group=@g)
 THROW 51000,N'革小物の設定が既に存在します。重複適用を中止しました。',1;
INSERT mst.category_groups(category_group,mode,allow_new_items,is_scrape_stopped,is_high_risk)
 SELECT @g,mode,allow_new_items,is_scrape_stopped,is_high_risk FROM mst.category_groups WHERE category_group=N'財布メンズ';
IF @@ROWCOUNT<>1 THROW 51001,N'財布メンズの設定を確認してください',1;
INSERT mst.presets_categories(category_id,category_name_ja,type_ebay,category_id_ebay,department,brand_id,is_collectibles,vendor_group,is_active)
 SELECT id,label,kind,2996,N'Men',0,0,@ys,1 FROM @cats;
INSERT mst.category_group_categories(category_group,category_id,is_brand_dependent,vendor_group)
 SELECT @g,id,0,@ys FROM @cats;
INSERT mst.presets_price_ranges(preset_group,category_group,low_usd_target,high_usd_target,low_jpy_target,high_jpy_target,vendor_code,delete_flag)
 SELECT preset_group,@g,low_usd_target,high_usd_target,low_jpy_target,high_jpy_target,vendor_code,0
 FROM mst.presets_price_ranges WHERE preset_group=N'川島' AND category_group=N'財布メンズ'
 AND vendor_code='YS' AND delete_flag=0 AND low_usd_target=100 AND high_usd_target=400;
IF @@ROWCOUNT<>1 THROW 51002,N'川島の価格設定を確認してください',1;
COMMIT;
