"""2026年10〜12月の違反通知。既存台帳に未登録のものだけを追加。既定は確認のみ。"""
from apps.common import listing_block

NOTICES = ["237279928433","820528736455","820397958616","237179701022","237168064711","237161574096","820304167037","237156217419","820300472375","820292833644","820292900689","820292745069","820289330102","820289330073","820231552494"]

def register(conn, *, apply=False):
    if apply and conn.autocommit:
        raise ValueError("transaction required")
    cur = conn.cursor()
    targets = []
    for lid in NOTICES:
        rows = cur.execute("""SELECT l.vendor_name,l.vendor_item_id,l.account,b.block_id,b.released_at,b.is_counterfeit
            FROM trx.listings l LEFT JOIN trx.listing_block b ON b.vendor_name=l.vendor_name
             AND b.vendor_item_id=l.vendor_item_id WHERE l.listing_id=?""", lid).fetchall()
        if len(rows)!=1 or rows[0][2] != ("BUZZ" if lid.startswith("820") else "川島"):
            raise ValueError(lid)
        vendor, sku, account, block, released, cf = rows[0]
        if released:
            raise ValueError("解除済みのため要確認 " + lid)
        if block and cf:
            continue
        targets.append((vendor,sku,account,lid))
    if apply:
        for vendor,sku,account,lid in targets:
            if not listing_block.add(vendor,sku,"eBay Counterfeit policy通知 " + lid,
                                     is_counterfeit=True, account=account,listing_id=lid,conn=conn):
                raise RuntimeError(lid)
    return targets


if __name__ == "__main__":
    import argparse
    from apps.common.utils import get_sql_server_connection
    cli = argparse.ArgumentParser()
    cli.add_argument("--apply-count", type=int)
    args = cli.parse_args()
    db = get_sql_server_connection()
    try:
        targets = register(db)
        print("対象", len(targets), [row[3] for row in targets])
        if args.apply_count is not None:
            if len(targets) != args.apply_count or register(db, apply=True) != targets or register(db):
                raise RuntimeError("対象が変化したため中止")
            db.commit()
    finally:
        db.close()
