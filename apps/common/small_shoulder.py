"""Conservative checks for small shoulder bags. Dimensions exclude strap."""
import re
import unicodedata

GROUP = "小型ショルダー"
MEN_GROUP = "小型ショルダーメンズ"
BAGS = {GROUP: ("169291", "Women"), MEN_GROUP: ("52357", "Men")}
LIMIT_CM = (30, 25, 12)  # width, height, depth
_AXES = ("横幅|横|幅|ヨコ|ワイド|W", "高さ|縦|タテ|H", "マチ幅|マチ|奥行き?|厚さ|D")
_COLORS = {
    "Black": "ブラック|黒|ノワール|black", "Brown": "ブラウン|茶色|茶(?!色)|エベヌ|brown",
    "Beige": "ベージュ|beige", "White": "ホワイト|白|white", "Navy": "ネイビー|紺|navy",
    "Blue": "ブルー|青|blue", "Red": "レッド|赤|ルージュ|red", "Pink": "ピンク|pink",
    "Green": "グリーン|緑|green", "Gray": "グレー|灰色|gr[ae]y", "Purple": "パープル|紫|purple",
    "Yellow": "イエロー|黄色|yellow", "Orange": "オレンジ|orange", "Multicolor": "マルチカラー",
}
_MATERIALS = {
    "Faux Leather": "合成皮革|合皮|フェイクレザー|PUレザー|PU革|人工皮革",
    "Canvas": "キャンバス|帆布|canvas", "PVC": "PVC|塩化ビニール",
    "Nylon": "ナイロン|nylon", "Leather": "レザー|本革|牛革|牛皮|羊革|leather",
    "Denim": "デニム|denim", "Polyester": "ポリエステル|polyester",
}


def _measurements(text):
    s = unicodedata.normalize("NFKC", text).replace("センチメートル", "cm").replace("センチ", "cm")
    # W20cmxH13cmxD3cm の x が軸名直前の英字として扱われないようにする。
    s = re.sub(r"(?<=\d)((?:\s*(?:cm|mm))?\s*)x(?=\s*[WHD]\s*[:約\d])", r"\1×", s, flags=re.I)
    # 三辺の順が明記され、全てに単位がある場合だけ個別の軸ラベルに展開する。
    measure = r"(\d+(?:\.\d+)?\s*(?:cm|mm))"
    s = re.sub(
        r"高さ\s*[x×]\s*幅\s*[x×]\s*奥行き?[\s)\]:]*"
        + measure + r"\s*[x×]\s*" + measure + r"\s*[x×]\s*" + measure
        + r"(?![a-z0-9]|[\s]*[~〜\-])",
        r" 高さ\1 幅\2 マチ\3 ", s, flags=re.I)
    s = re.sub(r"マチ、幅", "マチ", s).replace("(cm)", "cm").replace(": 中央", "")
    s = re.sub(r"(?:ショルダー|ストラップ|持ち手|ハンドル)(?:の)?(?:高さ|幅|長さ|マチ)", "ストラップ長", s)
    # 「横26～44cm」は大きい方を採用。商品番号の D123456 等は三辺に使わない。
    s = re.sub(r"(?<![a-z])("+"|".join(_AXES)+r")([ :約/()・]*)"
               r"(\d+(?:\.\d+)?)\s*(cm|mm)?\s*[~〜～\-]\s*(\d+(?:\.\d+)?)\s*(cm|mm)?",
               lambda m: m[1]+m[2]+m[3]+(m[4] or m[6] or "")+" "+m[1]+m[5]+(m[6] or m[4] or ""), s, flags=re.I)
    dims = []
    for axis in _AXES:
        matches = re.findall(
            rf"(?<![a-z])(?:{axis})[ :約/()・]*([0-9]+(?:\.[0-9]+)?) *(cm|mm)?"
            r"(?![\d.,]| *[~〜～\-ー]| *in(?:ch)?| *インチ)", s, re.I)
        values = []
        for number, unit in matches:
            if not unit and (float(number)>100 or not re.search(r"\d\s*cm",s,re.I)):
                continue
            values.append(float(number)/(10 if unit.lower()=="mm" else 1))
        dims.append(max(values, default=None))
    return tuple(dims)


def dimensions(text):
    dims = _measurements(text)
    return dims if None not in dims else None


def shipping_band(title, body):
    """本体の幅・高さ・奥行(cm)で原価を決める。明示された片辺の超過も優先。"""
    text = unicodedata.normalize("NFKC", (title or "") + "\n" + (body or ""))
    # 軸名がなくても最長辺と体積は順序に依存しない。単位なしのW/H/Dはcm相当の範囲だけ扱う。
    text = re.sub(r"\b(W\s*\d+(?:\.\d+)?)\s*[×x]\s*(H\s*\d+(?:\.\d+)?)\s*[×x]\s*(D\s*\d+(?:\.\d+)?)(?![\d.]|\s*(?:[a-z]|インチ))",
                  r"\1cm×\2cm×\3cm", text, flags=re.I)
    dims = _measurements(text)
    unlabelled_large = False
    if None in dims:
        n = r"(\d+(?:\.\d+)?)\s*"
        sep = r"(?:(?:cm|mm)\s*)?[×x]\s*"
        for m in re.finditer(r"(?<![\d.])"+n+sep+n+sep+n+r"(cm|mm)", text, re.I):
            units = set(re.findall("cm|mm", m[0].lower()))
            if len(units) != 1:
                continue
            a, b, c = (float(v)/(10 if "mm" in units else 1) for v in m.groups()[:3])
            if max(a,b,c) > 50 or round(a*b*c,6) > 20000:
                return "大型対象外", None
            if round(a*b*c,6) > 12000:
                unlabelled_large = True
    if any(x is not None and x > 50 for x in dims):
        return "大型対象外", None
    if unlabelled_large:
        return "大型", 7000
    if None in dims or any(x < lo for x, lo in zip(dims, (6, 5, 0.5))):
        return "寸法不明", 5000
    if all(x <= hi for x, hi in zip(dims, LIMIT_CM)):
        return "小型", 4000
    volume = round(dims[0] * dims[1] * dims[2], 6)
    if volume <= 12000:
        return "中型", 5000
    if volume <= 20000:
        return "大型", 7000
    return "大型対象外", None


def stored_shipping(conn, vendor, sku):
    """在庫確認・一覧での価格改定でも保存済みの仕入先情報に同じ計算を適用。"""
    with conn.cursor() as cur:
        cur.execute("SELECT title_jp, description FROM trx.vendor_item WHERE vendor_name=? AND vendor_item_id=?",
                    vendor, sku)
        row = cur.fetchone()
    if row is None:
        raise LookupError("バッグの仕入情報なし")
    # 新規対象外でも既存出品を寸法だけで終了しない。
    return shipping_band(row[0], row[1])[1] or 7000


def _attribute(title, body, label, mapping):
    field = re.search(rf"(?:{label})[ 】\]:・]*(.{{1,45}})", body, re.I)
    for source in ([field[1], title] if field else [title]):
        for name, pat in mapping.items():
            if re.search(pat, source, re.I):
                return name
    return None


def check(title, body, *, men=False):
    title, body = [unicodedata.normalize("NFKC", x or "") for x in (title, body)]
    wrong_department = r"レディー?ス|女性用|婦人|women[s’']*|ladies" if men else r"メンズ|男性用"
    if men and re.search(r"ショルダー(?:ベルト|ストラップ)|交換用|替え紐|ストラップ単体|ショルダー紐|未使用(?!に近い)", title):
        return None, "対象外/本体不明"
    if (re.search(wrong_department, title, re.I)
            or not re.search("ショルダー|斜め掛け|斜めがけ|ポシェット|クロスボディ|shoulder|crossbody", title, re.I)
            or re.search("新品|未使用品|ショルダーストラップ単体|ストラップのみ|紐のみ|ベルトのみ|セット|スーツケース|キャリー|ボストン|大型|大容量|A4|バッグ用|ショルダー紐|ストラップ単品", title, re.I)):
        return None, "対象外/本体不明"
    if shipping_band(title, body)[1] is None:
        return None, "大型対象外"
    color = _attribute(title, body, "カラー|色目|色味|色[:：】]|color", _COLORS)
    material = _attribute(title, body, "素材|材質|生地|material", _MATERIALS)
    if not color or not material:
        return None, "外装色/素材不明"
    if men:
        return {"C:Color": color, "C:Material": material, "C:Style": "Shoulder Bag", "C:Type": ""}, ""
    return {"C:Exterior Color": color, "C:Exterior Material": material,
            "C:Style": "Shoulder Bag", "C:Color": "", "C:Type": ""}, ""
