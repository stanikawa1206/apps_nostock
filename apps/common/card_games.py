"""R・Y・YSで同じカテゴリーを使うカードのゲーム識別。DB・通信なし。"""
import re
import unicodedata

ONE = "ワンピースカード"
DB = "ドラゴンボールカード"
WS = "ヴァイスシュヴァルツ"
NEW = (ONE, DB, WS)
GROUPS = ("トレカ", "遊戯王カード", *NEW)
FW = "Dragon Ball Super Card Game"
HERO = "Super Dragon Ball Heroes"
GAME = {"トレカ": "Pokémon TCG", "遊戯王カード": "Yu-Gi-Oh! TCG",
        ONE: "One Piece CCG", WS: "Weiss Schwarz"}
YS_GAMES = {67473: GAME["トレカ"], 67476: GAME["遊戯王カード"],
            67521: GAME[ONE], 67488: GAME[WS], 92113: FW, 67485: HERO}
EVIDENCE = {
    GAME[ONE]: r"ワンピース|ワンピカード|ワンピカ|ONE\s*PIECE|(?:OP|EB|PRB)\d{2}-\d{3}",
    GAME[WS]: r"ヴァイス(?:シュヴァルツ)?|WEI(?:SS|ẞ)\s*SCHWARZ|[A-Z0-9]{2,6}/[SW]\d{2,3}-",
    FW: r"フュージョンワールド|FUSION\s*WORLD|(?:FB|FS|SB|FP)\d{2}-\d{3}",
    HERO: r"ドラゴンボールヒーローズ|DRAGON BALL HEROES|SDBH|(?:BM|UM|UGM|MM|HGD|SH|HJ|HG|H|GM)\d{1,2}-(?:SEC|\d{2})",
}


def new_game(group, rec):
    """ラクマのDBは共通ブランド。ダイバーズ等や判別不能品を別ゲームで出さない。"""
    title = unicodedata.normalize("NFKC", rec.get("title_jp") or "").upper()
    desc = unicodedata.normalize("NFKC", rec.get("description") or "").upper()
    if re.search(r"ポケモン|ポケカ|遊戯王|ラッシュデュエル|ダイバーズ|SDV[0-9-]|DIVERS|"
                 r"REバース|RE:BIRTH|ヴァイスシュヴァルツブラウ|ホロライブカードゲーム|HOLOMEM|"
                 r"ユニオンアリーナ|UNION ARENA|カードダス|ガンバライジング", title):
        return None
    matches = {g for g, pattern in EVIDENCE.items() if re.search(pattern, title)}
    if not matches:
        if re.search(r"ポケモン|ポケカ|遊戯王|ダイバーズ|REバース|ホロライブカードゲーム", desc):
            return None
        matches = {g for g, pattern in EVIDENCE.items() if re.search(pattern, desc)}
    if len(matches) != 1:
        return None
    game = matches.pop()
    if game not in ((FW, HERO) if group == DB else (GAME[group],)):
        return None
    registered = str(rec.get("ys_registered_brand_id") or "")
    if registered.isdigit() and int(registered) in YS_GAMES and YS_GAMES[int(registered)] != game:
        return None
    if group == DB:
        if any(g != game and re.search(EVIDENCE[g], desc) for g in (FW, HERO)):
            return None
        preset = rec.get("preset") or ""
        if ("ヒーローズ" in preset and game != HERO) or ("DBFW" in preset and game != FW):
            return None
    return game


def stamped(text):
    return re.sub(r"(?i)\b(?:(?:facsimile|printed|foil[- ]stamped|hand|personally)[ -]?)?(?:signed|autograph(?:ed)?|signature)\b",
                  "Facsimile Signature", text)


# 販売中検索の新規登録専用。単品の収録元や鑑定セットは詳細確認に残す。
_CARD_HINT = re.compile(
    r"PSA|BGS|CGC|ARS\s*\d|鑑定|連番|プロモ|PROMO|収録|封入|特典|シングル|"
    r"\d{2,3}/(?:\d{2,3}|[A-Z]+-P)|[A-Z]{2,5}-JP\d{3}|[A-Z]{2,4}\d{2}-\d{3}|"
    r"(?<![A-Z])(?:SAR|SR|UR|AR|SEC)(?![A-Z])|パラレル|サイン|カードのみ|カード単体|カード単品")
_SEALED = re.compile(
    r"\d+\s*(?:BOX|ボックス|パック|PACKS?\b)|バラパック|未開封\s*(?:の)?(?:パック|PACK)|"
    r"シュリンク|ペリペリ|カートン|空箱|オリパ|構築済み?デッキ")
_BULK = re.compile(r"まとめ売り|引退品|大量セット")


def collection_kind(title):
    """判別できない場合は通常の詳細確認へ。単品・セットの出品可否は決めない。"""
    if not title:
        return "check"
    t = unicodedata.normalize("NFKC", title).upper()
    if _CARD_HINT.search(t):
        return "check"
    if _SEALED.search(t) or re.search(r"BOX|ボックス", t):
        return "box_pack"
    if _BULK.search(t):
        return "bulk"
    return "check"
