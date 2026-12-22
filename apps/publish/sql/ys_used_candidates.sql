-- 現行DBでは候補集計とtake_oneが dbo.fn_publish_candidate_rows を共有。
-- lookup再生成後に適用。別作業の修正を維持し、YS条件が想定と違う場合は中止。
DECLARE @body nvarchar(max)=OBJECT_DEFINITION(OBJECT_ID(N'dbo.fn_publish_candidate_rows',N'IF'));
DECLARE @old nvarchar(200)=N'AND ISNULL(v.item_condition_id, 0) BETWEEN 0 AND 4';
DECLARE @new nvarchar(200)=N'AND v.item_condition_id BETWEEN 2 AND 4 AND pl.is_active = 1';
IF @body IS NULL OR CHARINDEX(N'CREATE FUNCTION dbo.fn_publish_candidate_rows(',@body)=0
    THROW 51000,N'候補関数の定義を確認してください。',1;
IF CHARINDEX(@new,@body)>0 AND CHARINDEX(@old,@body)=0 RETURN;
IF CHARINDEX(@old,@body)=0 OR CHARINDEX(@old,@body,CHARINDEX(@old,@body)+1)>0
    OR CHARINDEX(N'vd.vendor_code <> ''YS''',@body)=0
    THROW 51001,N'YSの候補条件を確認してください。',1;
SET @body=REPLACE(@body,@old,@new);
SET @body=STUFF(@body,CHARINDEX(N'CREATE FUNCTION dbo.fn_publish_candidate_rows(',@body),6,N'ALTER');
EXEC sys.sp_executesql @body;
