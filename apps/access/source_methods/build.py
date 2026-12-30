"""開発用のAccessに取得管理フォームを作成。既存フォームの上書きはしない。"""
from pathlib import Path
import sys
import win32com.client
from apps.inventory import source_methods as sm

NAME = "コントロールマスター_取得管理"
EVENT = "[Event Procedure]"


def build(app):
    form = app.CreateForm()
    name = form.Name
    form.Width = 18900
    form.Caption = "コントロールマスター　取得方式・運用・障害"
    form.RecordSelectors = form.NavigationButtons = False
    form.DefaultView = 0
    form.OnLoad = EVENT
    form.TimerInterval = 30000
    form.OnTimer = EVENT

    def control(kind, key, x, y, w, h, label=""):
        c = app.CreateControl(name, kind, 0, "", "", x, y, w, h)
        c.Name = key
        c.FontName = "Meiryo UI"
        c.FontSize = 10
        if label:
            c.Caption = label
        if kind == 104:
            c.OnClick = EVENT
        return c

    events = []

    def combo(prefix, x, width, pairs, field):
        c = control(111, prefix + ident, x, top, width, 420)
        c.RowSourceType = "Value List"
        c.ColumnCount = 2
        c.ColumnWidths = "0;"+str(width)
        c.BoundColumn = 1
        c.RowSource = ";".join(f"{v};{label}" for v, label in pairs)
        c.LimitToList = True
        c.AllowValueListEdits = False
        c.AfterUpdate = EVENT
        events.append(f'Private Sub {prefix}{ident}_AfterUpdate()\nSaveCell "{k}", "{field}"\nEnd Sub')

    control(100, "heading", 250, 160, 8300, 520, "コントロールマスター   /   取得管理").FontSize = 15
    control(100, "stamp", 8500, 240, 6000, 350, "読込中")
    control(104, "master", 14600, 140, 2000, 530, "既存設定を表示")
    control(104, "reload", 16800, 140, 1500, 530, "再読込")
    for j, op in enumerate(sm.OPS):
        x = 1750 + j * 4200
        control(100, "title"+str(j), x, 830, 4000, 380, op).FontBold = True
        for i, code in enumerate(sm.VENDORS):
            top = 1350 + i * 1190
            ident = code+"_"+op
            if not j:
                control(100, "v"+code, 300, top, 1150, 420, code).FontBold = True
            if (code, op) not in sm.OPTIONS:
                control(100, "absent", x, top, 3400, 420, "対象外")
                continue
            k = sm.key(code, op)
            combo("m", x, 2010, [(v, "既存方式" if v==3 else sm.LABELS[v])
                                   for v in sm.OPTIONS[code, op] if v], "method")
            combo("r", x+2060, 1430, [(1, "稼働"), (0, "手動停止")], "running")
            btn = control(104, "b"+ident, x+3540, top, 540, 420, "詳細")
            btn.OnClick = EVENT
            events.append(f'Private Sub b{ident}_Click()\nPickCell "{k}"\nEnd Sub')
            control(100, "s"+ident, x, top+465, 4160, 625, "未確認").FontSize = 9
    control(100, "info", 300, 7400, 15000, 430,
            "各欄の下段は障害状態と実績。「詳細」で最終エラーを表示。方式変更では障害停止は解除されません。")
    control(104, "probe", 15800, 7370, 2450, 580, "復旧確認").Enabled = False
    control(100, "details", 300, 8010, 18100, 1900, "詳細")
    form.HasModule = True
    mod = form.Module
    if mod.CountOfLines:
        mod.DeleteLines(1, mod.CountOfLines)
    mod.AddFromString(Path(__file__).with_name("form.bas").read_text(encoding="utf8") + "\n".join(events))
    app.DoCmd.Save(2, name)
    app.DoCmd.Close(2, name, 1)
    app.DoCmd.Rename(NAME, 2, name)


if __name__ == "__main__":
    path = Path(sys.argv[1]).resolve()
    if path.suffix.lower() != ".accdb" or not path.stem.endswith("_dev"):
        raise ValueError("開発コピー *_dev.accdb のみ指定可")
    app = win32com.client.DispatchEx("Access.Application")
    try:
        app.OpenCurrentDatabase(str(path))
        db = app.CurrentDb()
        db.TableDefs("mst_control")
        build(app)
    finally:
        app.Quit(2)
