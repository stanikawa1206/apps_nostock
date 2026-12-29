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


def dimensions(text):
    s = unicodedata.normalize("NFKC", text).replace("センチメートル", "cm").replace("センチ", "cm")
    s = re.sub(r"マチ、幅", "マチ", s).replace("(cm)", "cm").replace(": 中央", "")
    s = re.sub(r"(?:ショルダー|ストラップ|持ち手|ハンドル)(?:の)?(?:高さ|幅|長さ|マチ)", "ストラップ長", s)
    if re.search(r"(?:幅|横|縦|高さ|マチ|[WHD])\D{0,6}\d+(?:\.\d+)?\s*(?:cm|mm)?\s*[~〜\-]", s, re.I):
        return None
    dims = []
    for axis in _AXES:
        matches = re.findall(
            rf"(?<![a-z])(?:{axis})[ :約/()・]*([0-9]+(?:\.[0-9]+)?) *(cm|mm)?"
            r"(?![\d.,]| *[~〜～\-ー]| *in(?:ch)?| *インチ)", s, re.I)
        if not matches:
            return None
        # Unlabelled units are accepted only beside explicit cm measurements.
        if any(not unit for _, unit in matches) and not re.search(r"\d\s*cm", s, re.I):
            return None
        dims.append(max(float(n) / (10 if u.lower() == "mm" else 1) for n, u in matches))
    return tuple(dims)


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
            or re.search("新品|未使用品|ストラップのみ|紐のみ|ベルトのみ|セット|スーツケース|キャリー|ボストン|大型|大容量|A4|バッグ用|ショルダー紐|ストラップ単品", title, re.I)):
        return None, "対象外/本体不明"
    dims = dimensions(title + "\n" + body)
    if not dims or not all(lo <= x <= hi for lo, x, hi in zip((6, 5, 0.5), dims, LIMIT_CM)):
        return None, "三辺不明/範囲外"
    color = _attribute(title, body, "カラー|色目|色味|色[:：】]|color", _COLORS)
    material = _attribute(title, body, "素材|材質|生地|material", _MATERIALS)
    if not color or not material:
        return None, "外装色/素材不明"
    if men:
        return {"C:Color": color, "C:Material": material, "C:Style": "Shoulder Bag", "C:Type": ""}, ""
    return {"C:Exterior Color": color, "C:Exterior Material": material,
            "C:Style": "Shoulder Bag", "C:Color": "", "C:Type": ""}, ""
