import json
import time
import duckdb
import psycopg2

FRIEND_IP = "10.10.5.198"
PG_DSN = f"dbname=goride host={FRIEND_IP} port=26257 user=goride_etl sslmode=disable"

TARGET_TABLES = [
    "service_zones",
    "promo_vouchers",
    "riders",
    "drivers",
    "driver_vehicles",
    "gopay_wallets",
    "goride_orders",
    "payments",
    "promo_redemptions",
    "order_status_logs",
    "trip_ratings_reviews",
    "wallet_transactions",
]

con = duckdb.connect("datalake.duckdb")
con.execute("""
    CREATE TABLE IF NOT EXISTS sync_watermark (
        table_name VARCHAR PRIMARY KEY,
        last_ts TIMESTAMPTZ
    );
""")

def map_pg_to_duckdb(data_type):
    dt = data_type.lower()
    if dt in ("integer", "smallint", "bigint"):
        return "BIGINT"
    if dt in ("numeric", "decimal"):
        return "DECIMAL(18,6)"
    if dt in ("real", "double precision"):
        return "DOUBLE"
    if dt == "boolean":
        return "BOOLEAN"
    if dt == "timestamp with time zone":
        return "TIMESTAMPTZ"
    if dt == "timestamp without time zone":
        return "TIMESTAMP"
    if dt == "date":
        return "DATE"
    if dt == "array":
        return "VARCHAR[]"
    return "VARCHAR"

def get_table_schema(pg_cur, tbl):
    pg_cur.execute("""
        SELECT column_name, data_type
        FROM information_schema.columns
        WHERE table_schema = 'public' AND table_name = %s
        ORDER BY ordinal_position
    """, (tbl,))
    col_defs = pg_cur.fetchall()

    pg_cur.execute("""
        SELECT kcu.column_name
        FROM information_schema.table_constraints tc
        JOIN information_schema.key_column_usage kcu
          ON tc.constraint_name = kcu.constraint_name
         AND tc.table_schema = kcu.table_schema
        WHERE tc.constraint_type = 'PRIMARY KEY'
          AND tc.table_schema = 'public'
          AND tc.table_name = %s
    """, (tbl,))
    pks = [r[0] for r in pg_cur.fetchall()]
    return col_defs, pks

def clean_row(row):
    return tuple(json.dumps(v) if isinstance(v, dict) else v for v in row)

def sync_once(pg_conn):
    ada_baru = False
    with pg_conn.cursor() as pg_cur:
        for tbl in TARGET_TABLES:
            try:
                col_defs, pks = get_table_schema(pg_cur, tbl)
                if not col_defs:
                    continue

                cols = [c[0] for c in col_defs]
                ts_col = "updated_at" if "updated_at" in cols else ("created_at" if "created_at" in cols else None)
                if not ts_col:
                    continue

                ddl_cols = ", ".join([f'"{c}" {map_pg_to_duckdb(dt)}' for c, dt in col_defs])
                con.execute(f'CREATE TABLE IF NOT EXISTS "{tbl}" ({ddl_cols});')

                res = con.execute("SELECT last_ts FROM sync_watermark WHERE table_name = ?", [tbl]).fetchone()
                last_ts = res[0] if res else "1970-01-01 00:00:00+00"

                pg_cur.execute(
                    f'SELECT * FROM public."{tbl}" WHERE "{ts_col}" > %s ORDER BY "{ts_col}" ASC',
                    (last_ts,),
                )
                rows = pg_cur.fetchall()

                if rows:
                    cleaned_rows = [clean_row(r) for r in rows]

                    if pks and all(pk in cols for pk in pks):
                        pk_indices = [cols.index(pk) for pk in pks]
                        where_pk = " AND ".join([f'"{pk}" = ?' for pk in pks])
                        pk_tuples = [tuple(r[i] for i in pk_indices) for r in cleaned_rows]
                        con.executemany(f'DELETE FROM "{tbl}" WHERE {where_pk}', pk_tuples)

                    placeholders = ", ".join(["?"] * len(cols))
                    con.executemany(f'INSERT INTO "{tbl}" VALUES ({placeholders})', cleaned_rows)

                    ts_idx = cols.index(ts_col)
                    max_ts = max(r[ts_idx] for r in rows)
                    con.execute(
                        "INSERT OR REPLACE INTO sync_watermark (table_name, last_ts) VALUES (?, ?)",
                        [tbl, max_ts],
                    )
                    print(f"[{time.strftime('%H:%M:%S')}] +{len(rows)} baris masuk/update di tabel '{tbl}'")
                    ada_baru = True
            except Exception as tbl_err:
                print(f"[{time.strftime('%H:%M:%S')}] Lewati tabel '{tbl}': {tbl_err}")

    if not ada_baru:
        print(f"[{time.strftime('%H:%M:%S')}] Standby, menunggu input dari web teman...")

print(f"Menghubungkan ke CockroachDB teman ({FRIEND_IP}:26257)...")
pg_conn = psycopg2.connect(PG_DSN)
pg_conn.autocommit = True
print("Terhubung! Memantau data baru setiap 3 detik...")

while True:
    try:
        if pg_conn.closed:
            pg_conn = psycopg2.connect(PG_DSN)
            pg_conn.autocommit = True
        sync_once(pg_conn)
    except Exception as e:
        print(f"[{time.strftime('%H:%M:%S')}] Gagal sync: {e}")
    time.sleep(3)