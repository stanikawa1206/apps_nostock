SET XACT_ABORT ON;
IF OBJECT_ID('trx.fetch_health') IS NULL
CREATE TABLE trx.fetch_health (
 control_key nvarchar(100) NOT NULL, host nvarchar(60) NOT NULL,
 method_id int NOT NULL, last_seen datetime2 NOT NULL,
 last_error nvarchar(500), failed_at datetime2, blocked bit NOT NULL DEFAULT 0,
 probe_url nvarchar(2000), requested_at datetime2, probe_after datetime2,
 probe_result nvarchar(200), version_id rowversion,
 PRIMARY KEY(control_key,host)
);
GO
CREATE OR ALTER VIEW mst.fetch_options AS
SELECT * FROM (VALUES
(N'fetch.M.fetch_active',1,1,'1,2'),
(N'fetch.M.fetch_sold',1,1,'1,2'),
(N'fetch.M.check_remaining',2,1,'2'),
(N'fetch.M.heavy_check_detail',2,1,'2'),
(N'fetch.MS.fetch_active',1,1,'1,2'),
(N'fetch.MS.fetch_sold',1,1,'1,2'),
(N'fetch.MS.check_remaining',4,1,'4,2'),
(N'fetch.MS.heavy_check_detail',4,1,'4,2'),
(N'fetch.R.fetch_active',1,0,'1'),
(N'fetch.R.fetch_sold',1,0,'1'),
(N'fetch.R.check_remaining',2,1,'2'),
(N'fetch.R.heavy_check_detail',1,0,'1'),
(N'fetch.Y.fetch_active',1,1,'1,2'),
(N'fetch.Y.fetch_sold',1,1,'1,2'),
(N'fetch.Y.check_remaining',1,1,'1,2'),
(N'fetch.Y.heavy_check_detail',1,1,'1,2'),
(N'fetch.YS.fetch_active',1,1,'1,2'),
(N'fetch.YS.check_remaining',1,1,'1,2'),
(N'fetch.YS.heavy_check_detail',1,1,'1,2')
) s(control_key,initial_method,initial_run,choices);
GO
INSERT mst.control(param_key,param_value)
SELECT x.k,x.v FROM mst.fetch_options o
CROSS APPLY (VALUES(o.control_key,o.initial_method),(N'run.'+o.control_key,o.initial_run)) x(k,v)
WHERE NOT EXISTS (SELECT 1 FROM mst.control c WHERE c.param_key=x.k);
GO
-- 旧ID 3を移行。運用・障害状態は変更しない。
UPDATE c SET param_value=1 FROM mst.control c JOIN mst.fetch_options o ON o.control_key=c.param_key
 WHERE o.choices='1,2' AND c.param_value=3 AND (o.control_key LIKE 'fetch.M.%' OR o.control_key LIKE 'fetch.MS.%');
UPDATE mst.control SET param_value=4
 WHERE param_key IN (N'fetch.MS.check_remaining',N'fetch.MS.heavy_check_detail') AND param_value=3;
UPDATE trx.fetch_health SET method_id=4
 WHERE control_key IN (N'fetch.MS.check_remaining',N'fetch.MS.heavy_check_detail') AND method_id=3;
GO
CREATE OR ALTER PROCEDURE trx.note_fetch
 @k nvarchar(100), @host nvarchar(60), @method int, @error nvarchar(500),
 @url nvarchar(2000), @blocked bit, @wait int=900
AS
BEGIN
 SET NOCOUNT ON;
 SET XACT_ABORT ON;
 BEGIN TRAN;
 IF NOT EXISTS(SELECT 1 FROM trx.fetch_health WITH(UPDLOCK,HOLDLOCK) WHERE control_key=@k AND host=@host)
   INSERT trx.fetch_health(control_key,host,method_id,last_seen) VALUES(@k,@host,@method,SYSDATETIME());
 UPDATE trx.fetch_health SET method_id=@method,last_seen=SYSDATETIME(),
   last_error=COALESCE(@error,last_error),failed_at=IIF(@error IS NULL,failed_at,SYSDATETIME()),
   blocked=@blocked,probe_url=IIF(@blocked=1,@url,NULL),requested_at=NULL,
   probe_after=IIF(@blocked=1,DATEADD(second,@wait,SYSDATETIME()),NULL),
   probe_result=IIF(@blocked=1,NULL,probe_result)
 WHERE control_key=@k AND host=@host AND (blocked=0 OR @blocked=1);
 COMMIT;
END
GO
CREATE OR ALTER VIEW mst.fetch_panel AS
SELECT o.control_key,o.choices,m.param_value method_id,r.param_value running,
 CASE WHEN b.host IS NOT NULL THEN 1
      WHEN o.control_key LIKE 'fetch.R.%' AND o.control_key<>'fetch.R.check_remaining'
       AND EXISTS(SELECT 1 FROM mst.control WHERE param_key=N'ラクマ403_確認待ち' AND param_value>0) THEN 1
      WHEN o.control_key IN ('fetch.M.fetch_active','fetch.M.fetch_sold','fetch.MS.fetch_active','fetch.MS.fetch_sold')
       AND EXISTS(SELECT 1 FROM mst.control WHERE param_key=N'検索API停止_開始' AND param_value IS NOT NULL) THEN 1 ELSE 0 END blocked,
 IIF(o.control_key LIKE 'fetch.R.%' AND o.control_key<>'fetch.R.check_remaining'
   AND EXISTS(SELECT 1 FROM mst.control WHERE param_key=N'ラクマ専用巡回' AND param_value>0),1,0) dedicated,
 IIF(e.host=N'@connect',N'監視',e.host) error_host,e.last_error last_error,
 CONVERT(varchar(19),e.failed_at,120) failed_at,
 CASE WHEN b.requested_at IS NOT NULL THEN N'復旧確認待ち'
      WHEN b.host IS NOT NULL THEN b.probe_result
      WHEN t.requested_at IS NOT NULL THEN N'接続確認待ち'
      WHEN t.last_seen>=ISNULL(e.failed_at,'20000101') THEN t.probe_result
      ELSE e.probe_result END probe_result,
 IIF(b.host IS NULL,0,1) can_recover,
 CONVERT(varchar(19),b.probe_after,120) retry_at,
 a.actual
FROM mst.fetch_options o JOIN mst.control m ON m.param_key=o.control_key
 JOIN mst.control r ON r.param_key=N'run.'+o.control_key
 LEFT JOIN trx.fetch_health t ON t.control_key=o.control_key AND t.host=N'@connect'
 OUTER APPLY (SELECT TOP 1 * FROM trx.fetch_health WHERE control_key=o.control_key AND blocked=1 ORDER BY failed_at DESC) b
 OUTER APPLY (SELECT TOP 1 * FROM trx.fetch_health WHERE control_key=o.control_key AND failed_at IS NOT NULL ORDER BY failed_at DESC) e
 OUTER APPLY (SELECT STRING_AGG(CONVERT(nvarchar(max),modes.mode_name),N'/') actual FROM
   (SELECT DISTINCT CASE method_id WHEN 1 THEN N'REQUESTS' WHEN 2 THEN N'PLAYWRIGHT' WHEN 4 THEN N'SELENIUM＋PW' ELSE N'未確認' END mode_name
    FROM trx.fetch_health WHERE control_key=o.control_key AND host<>N'@connect' AND last_seen>DATEADD(minute,-5,SYSDATETIME()) AND blocked=0) modes) a;
GO
CREATE OR ALTER PROCEDURE mst.set_fetch @k nvarchar(100), @field varchar(12), @val int, @old int
AS
BEGIN
 SET NOCOUNT ON;
 IF NOT EXISTS (SELECT 1 FROM mst.fetch_options WHERE control_key=@k AND
   ((@field='method' AND CHARINDEX(','+CONVERT(varchar(12),@val)+',',','+choices+',')>0)
     OR (@field='running' AND @val IN (0,1)) OR @field IN ('connect','probe')))
   THROW 51001,N'未対応の設定です',1;
 IF @field='connect'
 BEGIN
   SET XACT_ABORT ON;
   BEGIN TRAN;
   DECLARE @method int;
   SELECT @method=method_id FROM mst.fetch_panel WHERE control_key=@k AND blocked=0
     AND control_key NOT LIKE 'fetch.R.%';
   IF @method IS NULL THROW 51003,N'障害停止中または専用監視の対象です',1;
   IF NOT EXISTS(SELECT 1 FROM trx.fetch_health WITH(UPDLOCK,HOLDLOCK) WHERE control_key=@k AND host=N'@connect')
     INSERT trx.fetch_health(control_key,host,method_id,last_seen) VALUES(@k,N'@connect',@method,SYSDATETIME());
   UPDATE trx.fetch_health SET requested_at=SYSDATETIME(),method_id=@method,probe_result=NULL
     WHERE control_key=@k AND host=N'@connect' AND requested_at IS NULL
       AND (probe_after IS NULL OR probe_after<=SYSDATETIME());
   IF @@ROWCOUNT<>1 THROW 51004,N'確認中です。再確認は前回から1分後です',1;
   COMMIT;
   RETURN;
 END
 IF @field='probe'
 BEGIN
   UPDATE trx.fetch_health SET requested_at=SYSDATETIME()
   WHERE control_key=@k AND blocked=1 AND requested_at IS NULL;
   RETURN;
 END
 UPDATE mst.control SET param_value=@val
 WHERE param_key=CASE WHEN @field='running' THEN N'run.'+@k ELSE @k END AND param_value=@old;
 IF @@ROWCOUNT<>1 THROW 51002,N'他端末で設定変更済み。再読込してください',1;
END
GO
