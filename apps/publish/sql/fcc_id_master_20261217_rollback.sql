-- fcc_id_master_20261217.sql の取り消し。
-- 1) 先にコードを git revert で戻す（新しいコードの TAKE_ONE_SQL・heavy_check_detail は mst.fcc_id を読む。
--    表を先に消すと出品の候補の取得が失敗する）。
--    戻したコードでは「保留(FCC ID未確認)」の商品を外すのは谷川④ だけになり、他のアカウントは無線対応の腕時計を
--    FCC ID 無しで出品する従来の動作に戻る。
-- 2) 必要なら内容を保存してから表を削除する:
--    SELECT * FROM mst.fcc_id;  -- の結果を E:\backup\sqlserver\fcc_id_master_20261217\ に保存
IF OBJECT_ID('mst.fcc_id', 'U') IS NOT NULL
    DROP TABLE mst.fcc_id;
