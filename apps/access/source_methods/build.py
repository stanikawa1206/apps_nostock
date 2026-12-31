"""既存の ebay在庫管理.accdb に接続する。別のAccessファイルは作成しない。"""
from pathlib import Path
import argparse
import win32com.client
from apps.inventory import source_methods as sm

NAME = "コントロールマスター_取得管理"
EVENT = "[Event Procedure]"


INFO = "下段は障害状態と直近の実績。「詳細」で対象を選択。方式変更では停止を解除しません。"


def update_choices(app):
    """既存の対象フォームだけをデザイン表示で更新する。"""
    loaded = app.CurrentProject.AllForms(NAME).IsLoaded
    if loaded:
        if app.Forms(NAME).CurrentView != 1 or app.Forms(NAME).Dirty:
            raise RuntimeError("編集中のフォームは更新できません")
        app.DoCmd.Close(2, NAME, 2)
    app.DoCmd.OpenForm(NAME, 1)
    try:
        for (code, op), values in sm.OPTIONS.items():
            combo = app.Forms(NAME).Controls("m" + code + "_" + op)
            combo.RowSource = ";".join(f"{v};{sm.LABELS[v]}" for v in values if v)
            if sm.SELENIUM_PW in values:
                combo.FontSize = 9
        form = app.Forms(NAME)
        form.Controls("info").Width = 12700
        form.Controls("info").Caption = INFO
        form.Controls("probe").Caption = "復旧確認・解除"
        if "connectTest" not in [c.Name for c in form.Controls]:
            b = app.CreateControl(NAME, 104, 0, "", "", 13200, 7370, 2350, 580)
            b.Name = "connectTest"
            b.Caption = "接続確認"
            b.OnClick = EVENT
            b.FontName = "Meiryo UI"
            b.FontSize = 10
        mod = form.Module
        source = mod.Lines(1, mod.CountOfLines)
        events = source[source.index("Private Sub mM_fetch_active_AfterUpdate()"):]
        mod.DeleteLines(1, mod.CountOfLines)
        mod.AddFromString(Path(__file__).with_name("form.bas").read_text(encoding="utf8") + "\n" + events)
        app.DoCmd.Save(2, NAME)
    finally:
        app.DoCmd.Close(2, NAME, 2)
        if loaded:
            app.DoCmd.OpenForm(NAME)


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
            combo("m", x, 2010, [(v, sm.LABELS[v])
                                   for v in sm.OPTIONS[code, op] if v], "method")
            combo("r", x+2060, 1430, [(1, "稼働"), (0, "手動停止")], "running")
            btn = control(104, "b"+ident, x+3540, top, 540, 420, "詳細")
            btn.OnClick = EVENT
            events.append(f'Private Sub b{ident}_Click()\nPickCell "{k}"\nEnd Sub')
            control(100, "s"+ident, x, top+465, 4160, 625, "未確認").FontSize = 9
    control(100, "info", 300, 7400, 12700, 430, INFO)
    control(104, "connectTest", 13200, 7370, 2350, 580, "接続確認")
    control(104, "probe", 15800, 7370, 2450, 580, "復旧確認・解除").Enabled = False
    control(100, "details", 300, 8010, 18100, 1900, "詳細")
    form.HasModule = True
    mod = form.Module
    if mod.CountOfLines:
        mod.DeleteLines(1, mod.CountOfLines)
    mod.AddFromString(Path(__file__).with_name("form.bas").read_text(encoding="utf8") + "\n".join(events))
    app.DoCmd.Save(2, name)
    app.DoCmd.Close(2, name, 1)
    app.DoCmd.Rename(NAME, 2, name)


def validate_target(path, table, connection):
    if path.name.casefold() != "ebay在庫管理.accdb" or not path.is_file():
        raise ValueError("既存の ebay在庫管理.accdb を指定してください")
    props = {}
    for part in connection.split(";"):
        k, sep, v = part.partition("=")
        if sep:
            props[k.strip().casefold()] = v.strip().casefold()
    if (table.casefold() != "mst.control" or props.get("database") != "nostock"
            or props.get("dsn") != "nostock"):
        raise ValueError("mst_control の接続先が nostock / mst.control と一致しません")


def install(app, path, *, apply=False):
    if not path.samefile(app.CurrentProject.FullName):
        raise ValueError("Accessの接続先が指定ファイルと異なります")
    db = app.CurrentDb()
    table = db.TableDefs("mst_control")
    validate_target(path, table.SourceTableName, table.Connect)
    if NAME in (form.Name for form in app.CurrentProject.AllForms):
        return "導入済み（既存フォームを維持）"
    if not apply:
        return "未導入（確認のみ）"
    build(app)
    return "取得管理フォームを追加しました"


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("database", type=Path)
    parser.add_argument("--install", action="store_true", help="フォームがない場合のみ追加")
    args = parser.parse_args()
    path = args.database.resolve(strict=True)
    if path.name.casefold() != "ebay在庫管理.accdb":
        parser.error("既存の ebay在庫管理.accdb を指定してください")
    app = win32com.client.DispatchEx("Access.Application")
    try:
        app.OpenCurrentDatabase(str(path))
        print(install(app, path, apply=args.install))
    finally:
        app.Quit(2)


if __name__ == "__main__":
    main()
