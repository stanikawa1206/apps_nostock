Option Compare Database
Option Explicit
Private loading As Boolean
Private selectedKey As String

Private Function remote(ByVal stmt As String, ByVal rows As Boolean) As Object
    Dim q As Object
    Set q = CurrentDb.CreateQueryDef("")
    q.Connect = CurrentDb.TableDefs("mst_control").Connect
    q.ReturnsRecords = rows
    q.ODBCTimeout = 8
    q.SQL = stmt
    If rows Then
        Set remote = q.OpenRecordset(4)
    Else
        q.Execute 128
    End If
End Function

Private Function cell(ByVal k As String) As String
    cell = Replace(Mid$(k, 7), ".", "_")
End Function

Public Function RefreshGrid() As Boolean
    Dim r As Object, k As String, id As String, msg As String
    If loading Then Exit Function
    On Error GoTo failed
    loading = True
    Set r = remote("SELECT * FROM mst.fetch_panel", True)
    Do Until r.EOF
        k = r!control_key
        id = cell(k)
        Me("m" & id) = r!method_id
        Me("m" & id).Tag = CStr(r!method_id)
        Me("r" & id) = r!running
        Me("r" & id).Tag = CStr(r!running)
        msg = "正常"
        If r!blocked <> 0 Then msg = "障害停止"
        If r!dedicated <> 0 Then msg = msg & " 専用運用"
        Me("s" & id).Caption = msg & "  /  " & Nz(r!actual, "実績なし")
        Me("s" & id).ForeColor = IIf(r!blocked <> 0, RGB(185, 35, 25), RGB(25, 86, 84))
        If selectedKey = k Then
            msg = Nz(r!probe_result, "")
            If Left$(k, 8) = "fetch.R." Then
                If r!blocked <> 0 Then
                    msg = "広域403・10分監視中   " & msg
                Else
                    msg = "専用監視・直近実績 " & Nz(r!actual, "実績なし") & "   " & msg
                End If
            ElseIf r!can_recover <> 0 Then
                msg = msg & "   確認可能時刻 " & Nz(r!retry_at, "")
            ElseIf r!blocked <> 0 Then
                msg = "共有制限の復旧待ち"
            End If
            Me!details.Caption = k & "    " & msg & vbCrLf & "最終エラー   " & Nz(r!failed_at, "") & "   " & Nz(r!error_host, "") & "   " & Left$(Nz(r!last_error, "記録なし"), 500)
            Me!probe.Enabled = (r!can_recover <> 0)
            Me!connectTest.Enabled = (r!blocked = 0 Or Left$(k, 8) = "fetch.R.")
        End If
        r.MoveNext
    Loop
    r.Close
    Me!stamp.Caption = "直近5分の取得実績   " & Format(Now, "hh:nn:ss") & " 更新"
    loading = False
    RefreshGrid = True
    Exit Function
failed:
    Me!stamp.Caption = "読込失敗 " & Err.Description
    loading = False
End Function

Private Sub Form_Load()
    selectedKey = "fetch.Y.fetch_active"
    RefreshGrid
End Sub

Private Sub Form_Timer()
    On Error Resume Next
    If Screen.ActiveControl.ControlType = 111 Then Exit Sub
    RefreshGrid
End Sub

Public Function PickCell(ByVal k As String)
    selectedKey = k
    RefreshGrid
End Function

Public Function SaveCell(ByVal k As String, ByVal field As String)
    Dim c As Object, msg As String
    If loading Then Exit Function
    On Error GoTo failed
    Set c = Me(IIf(field = "method", "m", "r") & cell(k))
    selectedKey = k
    If Not IsNull(c.Value) Then
        Call remote("EXEC mst.set_fetch N'" & k & "','" & field & "'," & CLng(c.Value) & "," & CLng(c.Tag), False)
    End If
    RefreshGrid
    Exit Function
failed:
    msg = Err.Description
    RefreshGrid
    MsgBox msg, vbExclamation
End Function

Private Sub connectTest_Click()
    On Error GoTo failed
    Me!reload.SetFocus
    If Left$(selectedKey, 8) <> "fetch.R." Then
        Call remote("EXEC mst.set_fetch N'" & selectedKey & "','connect',0,0", False)
    End If
    RefreshGrid
    Exit Sub
failed:
    MsgBox Err.Description, vbExclamation
End Sub

Private Sub probe_Click()
    On Error GoTo failed
    Me!reload.SetFocus
    Call remote("EXEC mst.set_fetch N'" & selectedKey & "','probe',0,0", False)
    RefreshGrid
    Exit Sub
failed:
    MsgBox Err.Description, vbExclamation
End Sub

Private Sub reload_Click()
    RefreshGrid
End Sub

Private Sub master_Click()
    DoCmd.OpenTable "mst_control", acViewNormal, acReadOnly
End Sub
