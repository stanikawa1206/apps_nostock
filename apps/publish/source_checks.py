"""谷川②と貴文の追加仕入先。HTTP・DBにはアクセスしない。"""
import re
import unicodedata
from apps.common import card_games

Y = "ＰａｙＰａｙフリマ"
YS = "Yahoo!ショッピング"
R = "ラクマ"
HOLD = "保留(トレカ確認)"
GRADE = re.compile(r"(?<![A-Z])([A-Z]{2,6})\s*(10|[1-9](?:\.5)?)(?![\d.])")
RISK = re.compile(r"狙い|目指|相当|見込|未鑑定|未提出|鑑定なし|未グレード|グレードなし|非PSA|未開封パック|では無|でなく|では無く|ではござい|では有|狙う|を目標|取れる|獲得でき|狙える|狙え|狙っ|偽造|レプリカ|可能性|期待|候補|取れそう|では(?:ありま|な)|じゃな|非鑑定|鑑定用|鑑定前|鑑定に出|自己評価|鑑定予定|未取得|素体|NOT\s*PSA|LIKE\s*PSA|PSA\s*(?:9|10)\s*[～~〜/→?]|ケースのみ|空ケース")
MULTI = re.compile(r"(?:[2-9]|\d{2,})\s*(?:枚|点|個|種)(?:組|入|まとめ|セッ?ト|のセット)|連番|まとめ売り|BOX販売|デッキ販売|バラ売り|複数枚|2枚目も付")
OTHER = re.compile(r"ARS|SGC|CGC|BGS|GEM\s*MINT|グレーディング|鑑定|PSA|スラブ|未開封BOX|GRADED")
# Yの単品属性とタイトルの等級が一致する場合のみ、鑑定の否定とは無関係な定型句を除く。
Y_NOTICE = re.compile(
    r"完美品を保証(?:する)?(?:物|もの)ではありません"
    r"|キャンセル(?:させて(?:頂く|いただく)|する|になる)可能性"
    r"|(?:自身|自分)で(?:PSA)?鑑定に出しているワンオーナー品"
    r"|(?:鑑定評価以上の状態を保証するもの|傷が全く無いことが保証される訳)ではありません"
)
Y_DECK_NAME = re.compile(r"構築スタンダードデッキ|スタートデッキ")
POPULATION = re.compile(r"(?:全?世界|国内)\s*(?:で|に)?\s*(?:たった)?\s*\d+\s*枚")


def yahoo_grade(raw, title_grades, desc_grades, text):
    """範囲・その他は属性だけで等級を確定しない。"""
    gl = raw in ("BGS9.5 GL", "BGS10 GL")
    if raw not in ("PSA8以下", "その他") and not gl:
        return raw
    # GL 表記には数値があるため、タイトルとの一致を必須とし、本文の矛盾は後段で除く。
    if len(title_grades) != 1 or (not gl and title_grades != desc_grades):
        return raw
    grade = next(iter(title_grades))
    if re.search(r"(?:PSA|BGS|CGC)\s*\d+(?:\.\d+)?\s*(?:以下|以上|未満|程度|相当|[+～~/→]|OR\b)", text):
        return raw
    if raw == "PSA8以下" and re.fullmatch(r"PSA[1-8]", grade):
        return grade
    if raw == "その他" and re.fullmatch(r"CGC(?:10|[1-9](?:\.5)?)", grade):
        return grade
    if gl and raw == grade + " GL":
        return grade
    return raw


def norm(text):
    return unicodedata.normalize("NFKC", str(text or "")).upper().strip()


# 収録商品名・別売の案内は原文を保持し、単品判定の対象からだけ外す。
CARD_ID = re.compile(r"\d{2,3}/(?:\d{2,3}|[A-Z]+-P)|[A-Z]{2,5}-JP\d{3}|[A-Z]{2,4}-P\s+\d{2,3}")
RELEASE = re.compile(r"ハイクラスパック|スタートデッキ100|バトル強化セット|FUTURISTIC BOX|イントロパック|エントリーパック")
BUNDLE = re.compile(
    r"未開封|シュリンク|(?<!カード)本体|一式|付き|付属|同梱|まとめて|おまけ|セット売|セット販売|セットで|セット品"
    r"|二枚|三枚|(?<!\d)(?:[2-9]|\d{2,})\s*(?:枚(?!目)|点|個|種類|パック|BOX)"
    r"|(?:パック|BOX|セット|デッキ)(?:ごと|販売|のみ|付き|です)"
)


def single_context(vendor, title, desc):
    text = title + "\n" + desc
    if vendor not in (Y, R) or BUNDLE.search(POPULATION.sub("", text)):
        return title, desc
    ids = set(CARD_ID.findall(text))
    if len(ids) > 1:
        return title, desc
    if vendor == R:
        # ラクマは枚数属性がないため、本文にも同じカード名、収録の説明と枚数を要求。
        if not (ids and "収録" in desc and "1枚" in title and "1枚" in desc
                and len(title.split()[0]) >= 3 and title.split()[0] in desc):
            return title, desc
    clean = desc
    if vendor == Y and GRADE.search(title):
        if ids and "カード名" in desc:
            clean = re.sub(r"(?m)^[※\s]*値引き[・、]バラ売り不可\s*$", "", clean)
        clean = re.sub(r"別出品の[^。\n]{1,24}と連番です", "", clean)
        if "写真と同じ番号" in desc:
            clean = re.sub(r"複数枚欲しい方は相談してください。PSA10の\d+連番くらいはご用意可能です。", "", clean)
    release = RELEASE.findall(title)
    if len(release) == 1 and (ids or (release[0] == "エントリーパック" and POPULATION.search(title))):
        name = release[0]
        if (name == "FUTURISTIC BOX" and not re.search(r"FUTURISTIC BOXに(?:封入|収録)", desc)):
            return title, clean
        if name in desc or (vendor == Y and CARD_ID.search(title) and name == "ハイクラスパック") or (
                name == "エントリーパック" and clean != desc):
            return title.replace(name, " "), clean
    return title, clean


# 単品の裏付けがある場合だけ、収録元と別売案内を区別する。鑑定判定は原文で行う。
SOURCE_WORD = re.compile(r"BOX|ボックス|デッキ(?:セット)?|パック|セット")
SALE_NOTE = re.compile(
    r"まとめ売り(?:大?歓迎|可能|も可能|も可|のご相談)|連番(?:のご相談|狙いの商品|でも出品)"
    r"|写真を複数枚|画像を複数枚|複数枚(?:ご希望|欲しい方|購入希望)|別出品の[^。\n]{1,24}と連番です"
)
LOT = re.compile(
    r"未開封|シュリンク|カートン|封入率|オリパ|引退|コンプ|まとめ|一式|構築済|上下|おまけ|同梱|特典付き|デッキシールド"
    r"|各1|複数セット|同時販売|2連|お付け|おまけ|全\d+枚|2種|二点|三点|同時購入限定|カード付き|カード付属|デッキ付|パック付|ボックス付|BOX付"
    r"|バラ売り|連番|複数枚|プレイセット|二枚|三枚|各\s*1枚|全種|ペア|セット(?:販売|売|品|で|です)"
    r"|(?:BOX|ボックス|デッキ|パック)(?:ごと|本体|付き|販売|売り|のみ|です|付属)"
    r"|(?<!\d)(?:[2-9]|\d{2,})\s*(?:枚(?!目)|点|個|種)|\d+\s*(?:BOX|パック|箱)|[×✕]\s*\d"
)


def supported_single(vendor, title, desc):
    """Y は後続のシングルカード1枚属性が必須。ラクマは収録番号を二重照合。"""
    if vendor not in (Y, R):
        return False
    text = title + "\n" + desc
    ids = set(CARD_ID.findall(text))
    graded = re.search(r"(?<![A-Z])(?:PSA|ARS|BGS|CGC)\s*(?:10|[1-9])", title)
    if len(ids) > 1 or not (ids or graded):
        return False
    if re.search(r"[+＆&]\s*(?:BOX|ボックス|デッキ|パック)|(?:BOX|ボックス|デッキ|パック)と|(?:BOX|ボックス|デッキ|パック)\s*[×+]|(?:PSA|ARS|BGS|CGC)\s*\d+\s*枚", text):
        return False
    if len(re.findall(r"(?:PSA|ARS|BGS|CGC)\s*\d+", title)) > 1:
        return False
    if LOT.search(SALE_NOTE.sub("", POPULATION.sub("", text))):
        return False
    if vendor == R:
        if not ids or title == desc or not (CARD_ID.search(title) and CARD_ID.search(desc)):
            return False
        if not re.search(r"拡張パック|ハイクラスパック|スタートデッキ|プロモカードパック|スターターパック", title):
            return False
        if not re.search(r"収録|カード名|カード番号|スリーブ|1枚|カードの状態|傷|キズ", desc):
            return False
    terms = SOURCE_WORD.findall(title)
    if not terms:
        return vendor == Y and bool(SALE_NOTE.search(desc))
    if len(terms) != 1:
        return False
    term = terms[0]
    if re.search(r"(?:のみ|と一緒|を含む|一式|セット売り|まとめ売り|セット販売|まとめて|\+|×)$", title):
        return False
    if term == "セット" and not re.search(r"(?:ギフト|スペシャル|スターター|デラックス|強化|記念)セット", title):
        return False
    if term in ("BOX", "ボックス") and not re.search(r"プロモ|PROMO|収録|封入|[0-9]/[A-Z]+-P", text):
        return False
    if "構築スタンダードデッキ" in title and not CARD_ID.search(title):
        return False
    # 番号がない場合は、商品名と本文の両方で収録元・カードを確認する。
    if not CARD_ID.search(title):
        if not graded or term not in desc or not re.search(r"収録|封入|カード名|シングルカード", desc):
            return False
    return True


PAIR_CATEGORY = "183455"
PAIR_COUNT = re.compile(r"(?<!\d)2(?:枚(?:組|セット|のセット|とも|共|連番)|連番)")
PSA_TEN = re.compile(r"PSA\s*10(?!\d|[.+]\d|[+]|[・/、&と]\s*[1-9](?!\d))")


def psa_pair(vendor, group, rec):
    """単品とは独立した判定。2枚ともPSA10と確認できたセットに限る。"""
    if vendor not in (Y, R, YS) or group not in card_games.GROUPS:
        return False
    title, desc = norm(rec.get("title_jp")), norm(rec.get("description"))
    if title == desc or not PSA_TEN.search(title) or not PSA_TEN.search(desc):
        return False
    text = title + "\n" + desc
    if not re.search(r"連番|2枚|2点", title) or not (PAIR_COUNT.search(desc) or (PAIR_COUNT.search(title) and re.search(r"両方|どちらも|いずれも", desc))):
        return False
    if not (re.search(r"PSA\s*10(?:鑑定済み)?(?:の)?(?:カード)?[、\s]*(?:2枚|2連番)", desc)
            or re.search(r"(?:どちらも|両方|全て|すべて|いずれも|2枚とも|2枚共|2点とも)(?:が|とも|共に)?\s*PSA\s*10", desc)
            or re.search(r"PSA\s*10.{0,32}2枚セット", desc)):
        return False
    if ((group != card_games.WS and "ホロライブ" in text) or RISK.search(text) or re.search(
            r"BOX|ボックス|未開封|シュリンク|デッキ|オリパ|まとめ|バラ売|単品売|選択|おまけ|空箱|"
            r"ばら売|単品のみ|セットでは|鑑定番号のみ|PSA\s*10(?:では|じゃ|狙|相当)|パック販売|ケース販売|見本|観賞用|コピー|偽造|プロキシ|再鑑定|連番ではな|"
            r"ARS\s*\d|BGS|CGC|SGC|HOLOMEM|ホロライブカードゲーム|ラッシュデュエル|"
            r"PSA\s*10\s*[/・、&と]\s*[1-9](?!\d)|PSA\s*10\s*[+]|PSA\s*10未満|"
            r"(?<!\d)(?:1|[3-9]|\d{2,})(?:枚(?!目)|連番|点セット|個セット|種類)", text)
            or re.search(r"PSA\s*[-:]?\s*\d", PSA_TEN.sub("", text))):
        return False
    pokemon = bool(re.search(r"ポケモン|ポケカ|POK.MON", text))
    yugioh = bool(re.search(r"遊戯王|YU-GI-OH", text))
    if group in card_games.NEW:
        game = card_games.new_game(group, rec)
        if not game or pokemon or yugioh:
            return False
    elif pokemon == yugioh or (group == "トレカ") != pokemon:
        return False
    if vendor == YS:
        brand = str(rec.get("ys_registered_brand_id") or "")
        if group in card_games.NEW:
            return (2420 in (rec.get("ys_genre_ids") or []) and brand.isdigit()
                    and card_games.YS_GAMES.get(int(brand)) == game)
        return (2420 in (rec.get("ys_genre_ids") or [])
                and brand == ("67473" if pokemon else "67476"))
    if vendor == Y:
        if str(rec.get("yahoo_category_id")) != "2420":
            return False
        allowed = {"グレーディング": {"PSA10", "PSA 10"}, "枚数": {"2枚"},
                   "種別": {"複数カード", "複数カードセット", "セット", "まとめ売り"}}
        seen = set()
        for spec in rec.get("yahoo_specs") or []:
            if not isinstance(spec, dict):
                return False
            key = spec.get("name")
            if key in allowed:
                refs = spec.get("specRefs") or []
                if (key in seen or len(refs) != 1 or not isinstance(refs[0], dict)
                        or norm(refs[0].get("name")) not in allowed[key]):
                    return False
                seen.add(key)
    return True


def card_evidence(vendor, group, rec, graders):
    """商品属性と本文を照合し、既存のeBay変換に渡す共通属性を作る。"""
    title, desc = norm(rec.get("title_jp")), norm(rec.get("description"))
    text = title + "\n" + desc
    def hold(reason):
        return [], (HOLD, reason)
    if group in card_games.NEW and not card_games.new_game(group, rec):
        return hold("カードのゲーム不一致または特定不可")
    # Yで単品属性が確認できる場合、収録元の「拡張パック」はパック販売とは区別する。
    product = title.replace("拡張パック", "") if vendor == Y and "未開封" not in title and "パック販売" not in text else title
    # 鑑定母数と収録元だけを判定用タイトルから除く。原文、他の枚数・セット表記は残す。
    before_context = product
    product, single_desc = single_context(vendor, product, desc)
    relaxed = product != before_context
    relaxed = relaxed or single_desc != desc
    original = product
    if vendor in (Y, R) and not re.search(r"未開封|シュリンク|一式|付属|セット販売|セット売|全て出品", text):
        product = POPULATION.sub("", product)
        if (vendor == Y and group == "遊戯王カード" and "青眼の白龍" in title
                and "海馬セット" in title and re.search(r"海馬セット(?:の|に収録|版|収録)", desc)
                and not re.search(r"海馬セット(?:本体|付き|ごと)|アタッシュケース|同梱", text)):
            product = product.replace("海馬セット", "", 1)
    origin_only = product != original
    if origin_only and re.search(r"(?<!\d)(?:[2-9]|\d{2,})\s*枚(?!目)", POPULATION.sub("", desc)):
        return hold("単品を確認できない")
    # カード番号と収録元が確認できる場合に限る。後続の単品属性・等級検査も必須。
    deck = Y_DECK_NAME.search(title) if vendor == Y else None
    deck_origin = (
        deck and len(Y_DECK_NAME.findall(title)) == 1
        and re.search(r"\d{2,3}/\d{2,3}", title)
        and re.search(deck.group() + r"[^\n。]{0,50}に収録", desc)
        and not re.search(r"未開封|シュリンク|デッキ(?:ごと|一式|付き|付属|本体)|全\d+枚|[2-9]\d*個", text)
    )
    if deck_origin:
        product = Y_DECK_NAME.sub("", product)
    context_single = False
    if not title or MULTI.search(title + "\n" + single_desc) or re.search(r"BOX|ボックス|デッキ|パック|セット|オリパ|まとめ|(?:[2-9]|\d{2,})枚", product):
        context_single = bool(title) and supported_single(vendor, title, desc)
        if not context_single:
            return hold("単品を確認できない")
    if re.search(r"ホロライブカードゲーム|HOLOMEM", title):
        return hold("ゲーム不一致")
    if (group == "トレカ" and re.search(r"遊戯王|YU-GI-OH", title)) or (
        group == "遊戯王カード" and re.search(r"ポケモン|ポケカ|POK.MON|ラッシュデュエル", title)):
        return hold("ゲーム不一致")
    if vendor == YS and str(rec.get("ys_registered_brand_id") or "") in ("67473","67476"):
        if str(rec["ys_registered_brand_id"]) != ("67473" if group == "トレカ" else "67476"):
            return hold("商品ページのゲーム不一致")
    if vendor == YS and 2420 not in (rec.get("ys_genre_ids") or []):
        return hold("YSのカードカテゴリー不一致")
    if vendor == Y and str(rec.get("yahoo_category_id")) != "2420":
        return hold("フリマのカードカテゴリー不一致")
    fields = {}
    if vendor == Y:
        for spec in rec.get("yahoo_specs") or []:
            if not isinstance(spec, dict):
                return hold("属性形式不明")
            key = spec.get("name")
            if key in ("種別", "枚数", "グレーディング"):
                values = [norm(v.get("name")) for v in spec.get("specRefs") or []]
                if len(values) != 1 or not values[0] or key in fields:
                    return hold("属性不明・重複")
                fields[key] = values[0]
        if fields.get("種別") != "シングルカード" or fields.get("枚数") != "1枚":
            return hold("単品1枚の属性なし")
    raw = fields.get("グレーディング", "")
    supported = set(graders) | {"ARS", "SGC", "CGC", "PSA", "BGS"}
    def grades(t):
        return {a+b for a,b in GRADE.findall(t) if a in supported}
    t, d = grades(title), grades(desc)
    grade = ""
    if raw.startswith("ARS"):
        # 米国183454のOther。属性と商品名で等級を確定できる単品だけ。10+の丸めは禁止。
        card_text = re.sub(r"鑑定書[もがは]?(?:付属|付き)|(?:クッション|緩衝材|追跡補償)付き", "", text)
        if (not re.fullmatch(r"ARS(?:10|[1-9])", raw) or t != {raw}
                or len(re.sub(r"ARS\s*\d+", "", title).strip()) < 2
                or re.search(r"ARS\s*\d+\s*(?:[+.~/→?]|プラス|相当|以上|以下|狙)", text)
                or re.search(r"鑑定書のみ|ケースだけ|鑑定書だけ|ARS\s*\d+\s*と\s*\d+", text)
                or BUNDLE.search(POPULATION.sub("", card_text))):
            return hold("ARS等級の裏付け不足または対象外")
    if raw and raw != "なし":
        raw = yahoo_grade(raw, t, d, text)
        match = GRADE.fullmatch(raw)
        if not match or match[1] not in graders or (match[1] == "PSA" and match[2] == "9.5"):
            return hold("鑑定属性を解析できない")
        grade = match[1]+match[2]
        if (t | d) - {grade}:
            return hold("鑑定属性と表記が不一致")
    elif t or d:
        if raw == "なし" or title == desc or t != d or len(t) != 1 or not t <= {"PSA9", "PSA10"}:
            return hold("鑑定情報が矛盾または裏付け不足")
        grade = next(iter(t))
    elif OTHER.search(text) or re.search(r"(?<![A-Z])(?:"+"|".join(map(re.escape,supported))+r")\s*[-:#]?\s*\d",text):
        return hold("鑑定品の可能性あり")
    ungraded_release = (not grade and product != before_context and CARD_ID.search(title)
                        and re.search(r"SAR|SSR|SR|CSR|プロモ|PROMO", title))
    if context_single and vendor == Y:
        if grade and (t != {grade} or raw != grade):
            return hold("収録元の等級を確認できない")
        if not grade and not CARD_ID.search(title):
            return hold("単品のカード番号なし")
    if relaxed and vendor == Y and not ungraded_release and (not grade or t != {grade} or raw != grade):
        return hold("収録元の単品鑑定が確認できない")
    if origin_only and (not grade or t != {grade} or (vendor == Y and raw != grade)):
        return hold("単品を確認できない")
    if grade and any(code in text and not grade.startswith(code) for code in ("PSA","BGS","CGC","ARS","SGC")):
        return hold("別の鑑定機関を併記")
    risk_text = text
    if vendor == Y and raw and grade and t == {grade}:
        risk_text = title + "\n" + Y_NOTICE.sub(" ", desc)
    elif deck_origin:
        return hold("収録デッキの単品鑑定が確認できない")
    if grade and (RISK.search(risk_text) or re.search(r"(?:PSA|BGS|CGC|ARS)\s*(?:9|10)\s*(?:未満|以上|以下|風|級|程度|並|も可|なら|取|とれ|を狙|でない)",text)):
        return hold("鑑定の否定・推測・比較表現")
    attrs = [{"text":"種別","values":[{"text":"シングルカード 1枚"}]}]
    if grade:
        attrs.append({"text":"グレード","values":[{"text":grade}]})
    return attrs,None


CAMERA = {"Digital Single-Lens Reflex":47735, "Mirrorless Camera":47734,
          "Compact Digital Camera":19801, "Camcorders":49429}
KINDS = {
    47735:r"(?<!ミラーレス)一眼レフ|DSLR|EOS\s*(?:KISS\s*X|[1-9]\d*D)|NIKON\s*D\d{2,4}\b",
    47734:r"ミラーレス|EOS\s*[MR]\d*|OLYMPUS\s*PEN|E-P[LМ]?\d|ILCE-|NEX-|LUMIX\s*DC-G|α(?:6\d{3}|7[A-Z]*\d*)\b|FUJIFILM\s*X-[TEHS]",
    19801:r"コンパクトデジタル|コンデジ|COOLPIX|IXY|CYBER-?SHOT|POWERSHOT|FINEPIX|DSC-|EXILIM|RICOH\s*GR",
    49429:r"ビデオカメラ|ハンディカム|HANDYCAM|GOPRO|アクションカメラ|HDR-[A-Z]|FDR-[A-Z]|HC-[A-Z]",
}
ACCESSORY = re.compile(r"(?:バッテリー|電池|充電器|ケース|ポーチ|ストラップ|キャップ|フード|フィルター|アダプタ[ー]?|グリップ|リモコン|液晶保護|三脚|説明書|ケーブル|バッグ|ハウジング|BATTERY|CHARGER|ADAPTER|COVER)(?!\s*(?:付き|付属|付|同梱))")
LENS = re.compile(r"交換レンズ|単焦点|ズームレンズ|[0-9]\s*MM\s*(?:[A-Z-]+\s*)?F/?\d|EF-S?\s*\d|NIKKOR|レンズ単体")
def camera_problem(group, typ, rec):
    expected = 2465 if group == "レンズ" else CAMERA.get(typ)
    genres = rec.get("ys_genre_ids") or []
    if not expected or not genres or genres[-1] != expected:
        return "商品ページのカテゴリー不一致"
    title = norm(rec.get("title_jp"))
    desc = norm(rec.get("description"))
    if not title or ACCESSORY.search(title) or (re.search(r"本体(?:は)?(?:なし|無し|付属しません)|付属品のみ|レンズのみの出品|本体は含",desc) and expected != 2465):
        return "付属品または本体なし"
    if re.search(r"(?:ケース|充電器|バッテリー|アダプター|付属品|箱)のみ(?:です|の出品)",desc):
        return "付属品のみ"
    kinds = {k for k,pat in KINDS.items() if re.search(pat,title)}
    kit = re.search(r"レンズキット|ズームキット|レンズ付|ダブルズーム|レンズセット|ボディと",title)
    if re.search(r"^(?:.*?)(?:用|対応)\s*(?:互換|純正)?\s*(?:交換部品|液晶|バッテリ|リモコン|部品|マウントアダプタ|充電)",title):
        return "周辺機器"
    if expected == 2465:
        if kit or re.search(r"ボディ|本体|カメラ付", title) or (kinds and not LENS.search(title)):
            return "交換レンズ単体でない"
    elif kinds - {expected} or (LENS.search(title) and not kit):
        return "カメラ種別違い・レンズ単体"
    elif not kinds and not kit and not re.search(KINDS[expected],desc):
        return "本体の種別・型番を確認できない"
    return None
