-- 2026-12-11 YS 国内到着見込みでLTを選択。既存出品は実際のoffer確認までNULL。
SET XACT_ABORT ON;
SET LOCK_TIMEOUT 4000;
BEGIN TRY
    BEGIN TRANSACTION;
    IF COL_LENGTH('mst.ebay_accounts','ys_lt10_policy_id') IS NULL
        ALTER TABLE mst.ebay_accounts ADD ys_lt10_policy_id nvarchar(50) NULL;
    IF COL_LENGTH('trx.listings','ys_handling_days') IS NULL
        ALTER TABLE trx.listings ADD ys_handling_days tinyint NULL;
    -- 新規列の解決はALTER後。現行LT5が変更されていたら上書きしない。
    EXEC sys.sp_executesql N'
        UPDATE a SET ys_lt10_policy_id = m.lt10
        FROM mst.ebay_accounts a
        JOIN (VALUES (N''川島'', N''252519787016'', N''281417488016''),
                     (N''貴文'', N''276376653018'', N''286409254018'')) m(account,lt5,lt10)
          ON a.account=m.account AND a.fulfillment_policy_id=m.lt5
        WHERE a.ys_lt10_policy_id IS NULL OR a.ys_lt10_policy_id=m.lt10;
        IF @@ROWCOUNT <> 2 THROW 51000, N''YS LTポリシーの登録対象が2件でない'', 1;';
    COMMIT;
END TRY
BEGIN CATCH
    IF XACT_STATE() <> 0 ROLLBACK;
    THROW;
END CATCH;
