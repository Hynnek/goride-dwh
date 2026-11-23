import os
import tempfile
import psycopg2
import duckdb

CRDB_CONFIG = {
    "host": "localhost",
    "port": 26257,
    "dbname": "goride_oltp",
    "user": "etl_reader",
    "password": "EtlReader2026!",
    "sslmode": "verify-full",
    "sslrootcert": "certs/ca.crt",
    "sslcert": "certs/client.etl_reader.crt",
    "sslkey": "certs/client.etl_reader.key",
}

LAKE_DB = "datalake.duckdb"
DWH_DB = "dwh_goride.duckdb"
EXPORT_DIR = "powerbi_export"

TABLE_COLUMNS = {
    "service_zones": ["zone_id", "region_name", "city_name", "zone_name", "base_fare_per_km", "minimum_fare", "updated_at"],
    "promo_vouchers": ["promo_code", "promo_name", "discount_type", "discount_value", "max_discount", "valid_until", "updated_at"],
    "riders": ["rider_id", "full_name", "phone", "email", "city", "goclub_tier", "region", "created_at", "updated_at"],
    "drivers": ["driver_id", "driver_name", "phone", "sim_c_number", "home_city", "driver_tier", "account_status", "region", "joined_at", "updated_at"],
    "driver_vehicles": ["vehicle_id", "driver_id", "vehicle_plate", "vehicle_brand", "vehicle_color", "manufacture_year_raw", "is_active", "region", "updated_at"],
    "gopay_wallets": ["wallet_id", "owner_id", "owner_type", "balance_raw", "wallet_status", "region", "updated_at"],
    "goride_orders": ["order_id", "rider_id", "driver_id", "vehicle_id", "pickup_zone_id", "dropoff_zone_id", "distance_km_raw", "estimated_fare_raw", "surge_multiplier_raw", "order_status", "order_time_raw", "region", "updated_at"],
    "order_status_logs": ["log_id", "order_id", "status_step", "event_time_raw", "actor_role", "region", "updated_at"],
    "payments": ["payment_id", "order_id", "wallet_id", "promo_code", "payment_method", "gross_amount_raw", "discount_amount_raw", "platform_fee_raw", "payment_status", "paid_at_raw", "region", "updated_at"],
    "trip_ratings_reviews": ["review_id", "order_id", "rider_id", "driver_id", "rating_score_raw", "feedback_tag", "review_comment", "region", "updated_at"]
}

def extract_incremental_all(crdb_conn, lake_conn):
    print("=== TAHAP 1: INCREMENTAL EXTRACT 10 TABEL KE DATA LAKE ===")
    for tbl, cols in TABLE_COLUMNS.items():
        last_wm = lake_conn.execute("SELECT last_updated_at FROM etl_watermark WHERE table_name = ?", [tbl]).fetchone()[0]
        cols_str = ", ".join(cols)
        
        with tempfile.NamedTemporaryFile(mode="w+", suffix=".csv", delete=False) as tmp:
            tmp_path = tmp.name
            with crdb_conn.cursor() as cur:
                sql = f"COPY (SELECT {cols_str} FROM {tbl} WHERE updated_at > '{last_wm}') TO STDOUT WITH (FORMAT CSV, HEADER TRUE)"
                cur.copy_expert(sql, tmp)
        
        # Masukkan data mentah (termasuk 5% sampah) ke raw_* (Data Swamp)
        lake_conn.execute(f"""
            INSERT INTO raw_{tbl} ({cols_str})
            SELECT {cols_str} FROM read_csv_auto('{tmp_path}', all_varchar=true)
        """)
        
        cnt = lake_conn.execute(f"SELECT COUNT(*) FROM read_csv_auto('{tmp_path}', all_varchar=true)").fetchone()[0]
        if cnt > 0:
            lake_conn.execute(f"""
                UPDATE etl_watermark
                SET last_updated_at = (SELECT MAX(updated_at) FROM raw_{tbl})
                WHERE table_name = '{tbl}'
            """)
        os.remove(tmp_path)
        print(f"  -> {tbl:22s}: {cnt:,} baris baru ditarik (watermark > {last_wm})")

def run_etlt_galaxy_schema(lake_conn):
    print("\n=== TAHAP 2: CLEANSING, KARANTINA (data_prob) & ETLT GALAXY SCHEMA ===")
    lake_conn.execute(f"ATTACH '{DWH_DB}' AS dwh;")

    # ------------------------------------------------------------------------
    # 1. REFERENSI: dim_zone & dim_promo
    # ------------------------------------------------------------------------
    lake_conn.execute("""
        INSERT OR IGNORE INTO dwh.dim_zone (zone_id, region_name, city_name, zone_name, base_fare_per_km)
        SELECT DISTINCT ON (zone_id) zone_id, region_name, city_name, zone_name, CAST(base_fare_per_km AS DECIMAL(10,2))
        FROM raw_service_zones ORDER BY zone_id, updated_at DESC;

        INSERT OR IGNORE INTO dwh.dim_promo (promo_code, promo_name, discount_type, discount_value)
        SELECT DISTINCT ON (promo_code) promo_code, promo_name, discount_type, CAST(discount_value AS DECIMAL(10,2))
        FROM raw_promo_vouchers ORDER BY promo_code, updated_at DESC;
    """)

    # ------------------------------------------------------------------------
    # 2. RIDERS -> data_prob + dwh.dim_rider (SCD Type 2)
    # ------------------------------------------------------------------------
    lake_conn.execute("""
        INSERT INTO data_prob (source_table, record_pk, raw_payload, error_category, error_reason)
        SELECT 'riders', rider_id, full_name || '|' || COALESCE(email,'') || '|' || COALESCE(phone,''),
               'FORMAT_ERROR', 'Email tanpa @ atau format nomor HP bukan digit'
        FROM raw_riders
        WHERE COALESCE(email,'') NOT LIKE '%@%.%' OR COALESCE(phone,'') NOT SIMILAR TO '[0-9]{10,15}';

        CREATE OR REPLACE TEMP TABLE clean_riders AS
        SELECT DISTINCT ON (rider_id)
            rider_id, TRIM(full_name) AS full_name, TRIM(city) AS city, TRIM(goclub_tier) AS goclub_tier, updated_at
        FROM raw_riders
        WHERE COALESCE(email,'') LIKE '%@%.%' AND COALESCE(phone,'') SIMILAR TO '[0-9]{10,15}'
        ORDER BY rider_id, updated_at DESC;

        UPDATE dwh.dim_rider AS tgt
        SET end_date = src.updated_at, is_current = FALSE
        FROM clean_riders AS src
        WHERE tgt.rider_id = src.rider_id AND tgt.is_current = TRUE
          AND (tgt.city <> src.city OR tgt.goclub_tier <> src.goclub_tier);

        INSERT INTO dwh.dim_rider (rider_id, full_name, city, goclub_tier, effective_date, end_date, is_current)
        SELECT src.rider_id, src.full_name, src.city, src.goclub_tier, src.updated_at, NULL, TRUE
        FROM clean_riders src
        LEFT JOIN dwh.dim_rider tgt ON src.rider_id = tgt.rider_id AND tgt.is_current = TRUE
        WHERE tgt.rider_id IS NULL;
    """)

    # ------------------------------------------------------------------------
    # 3. DRIVERS -> data_prob + dwh.dim_driver (SCD Type 6)
    # ------------------------------------------------------------------------
    lake_conn.execute("""
        INSERT INTO data_prob (source_table, record_pk, raw_payload, error_category, error_reason)
        SELECT 'drivers', driver_id, driver_name || '|' || COALESCE(sim_c_number,'') || '|' || COALESCE(account_status,''),
               'MISSING_OR_INVALID_ENUM', 'Nomor SIM C kosong atau status akun tidak valid'
        FROM raw_drivers
        WHERE TRIM(COALESCE(sim_c_number, '')) = '' OR account_status NOT IN ('Active', 'Suspended');

        CREATE OR REPLACE TEMP TABLE clean_drivers AS
        SELECT DISTINCT ON (driver_id)
            driver_id, TRIM(driver_name) AS driver_name, TRIM(home_city) AS home_city,
            TRIM(driver_tier) AS driver_tier, account_status, updated_at
        FROM raw_drivers
        WHERE TRIM(COALESCE(sim_c_number, '')) <> '' AND account_status IN ('Active', 'Suspended')
        ORDER BY driver_id, updated_at DESC;

        CREATE OR REPLACE TEMP TABLE changed_drivers AS
        SELECT src.*, tgt.historical_city AS old_city, tgt.historical_tier AS old_tier
        FROM clean_drivers src
        JOIN dwh.dim_driver tgt ON src.driver_id = tgt.driver_id AND tgt.is_current = TRUE
        WHERE tgt.historical_city <> src.home_city OR tgt.historical_tier <> src.driver_tier;

        -- Tutup baris aktif lama (Type 2)
        UPDATE dwh.dim_driver AS tgt
        SET end_date = src.updated_at, is_current = FALSE
        FROM changed_drivers AS src
        WHERE tgt.driver_id = src.driver_id AND tgt.is_current = TRUE;

        -- Update atribut current di semua baris historis driver tersebut (Type 1)
        UPDATE dwh.dim_driver AS tgt
        SET current_city = src.home_city, current_tier = src.driver_tier
        FROM changed_drivers AS src
        WHERE tgt.driver_id = src.driver_id;

        -- Sisipkan baris baru dengan previous_city & previous_tier (Type 3 + Type 2)
        INSERT INTO dwh.dim_driver (
            driver_id, driver_name, current_city, historical_city, previous_city,
            current_tier, historical_tier, previous_tier, account_status,
            effective_date, end_date, is_current
        )
        SELECT
            src.driver_id, src.driver_name,
            src.home_city, src.home_city, COALESCE(chg.old_city, src.home_city),
            src.driver_tier, src.driver_tier, COALESCE(chg.old_tier, src.driver_tier),
            src.account_status, src.updated_at, NULL, TRUE
        FROM clean_drivers src
        LEFT JOIN changed_drivers chg ON src.driver_id = chg.driver_id
        LEFT JOIN dwh.dim_driver tgt ON src.driver_id = tgt.driver_id AND tgt.is_current = TRUE
        WHERE tgt.driver_id IS NULL;
    """)

    # ------------------------------------------------------------------------
    # 4. DRIVER VEHICLES -> data_prob + dwh.dim_vehicle (SCD Type 2)
    # ------------------------------------------------------------------------
    lake_conn.execute("""
        INSERT INTO data_prob (source_table, record_pk, raw_payload, error_category, error_reason)
        SELECT 'driver_vehicles', vehicle_id, COALESCE(vehicle_plate,'') || '|' || COALESCE(manufacture_year_raw,''),
               'OUT_OF_RANGE', 'Plat nomor kosong atau tahun pembuatan kendaraan tidak valid'
        FROM raw_driver_vehicles
        WHERE TRIM(COALESCE(vehicle_plate, '')) = ''
           OR TRY_CAST(manufacture_year_raw AS INTEGER) IS NULL
           OR TRY_CAST(manufacture_year_raw AS INTEGER) NOT BETWEEN 2005 AND 2026;

        CREATE OR REPLACE TEMP TABLE clean_vehicles AS
        SELECT DISTINCT ON (vehicle_id)
            vehicle_id, driver_id, TRIM(vehicle_plate) AS vehicle_plate, TRIM(vehicle_brand) AS vehicle_brand,
            TRIM(vehicle_color) AS vehicle_color, TRY_CAST(manufacture_year_raw AS INTEGER) AS manufacture_year, updated_at
        FROM raw_driver_vehicles
        WHERE TRIM(COALESCE(vehicle_plate, '')) <> ''
          AND TRY_CAST(manufacture_year_raw AS INTEGER) BETWEEN 2005 AND 2026
        ORDER BY vehicle_id, updated_at DESC;

        UPDATE dwh.dim_vehicle AS tgt
        SET end_date = src.updated_at, is_current = FALSE
        FROM clean_vehicles AS src
        WHERE tgt.vehicle_id = src.vehicle_id AND tgt.is_current = TRUE
          AND tgt.vehicle_plate <> src.vehicle_plate;

        INSERT INTO dwh.dim_vehicle (vehicle_id, driver_id, vehicle_plate, vehicle_brand, vehicle_color, manufacture_year, effective_date, end_date, is_current)
        SELECT src.vehicle_id, src.driver_id, src.vehicle_plate, src.vehicle_brand, src.vehicle_color, src.manufacture_year, src.updated_at, NULL, TRUE
        FROM clean_vehicles src
        LEFT JOIN dwh.dim_vehicle tgt ON src.vehicle_id = tgt.vehicle_id AND tgt.is_current = TRUE
        WHERE tgt.vehicle_id IS NULL;
    """)

    # ------------------------------------------------------------------------
    # 5. AUDIT GOPAY WALLETS -> data_prob
    # ------------------------------------------------------------------------
    lake_conn.execute("""
        INSERT INTO data_prob (source_table, record_pk, raw_payload, error_category, error_reason)
        SELECT 'gopay_wallets', wallet_id, owner_id || '|' || COALESCE(balance_raw,''),
               'NEGATIVE_VALUE', 'Saldo GoPay negatif atau non-numerik'
        FROM raw_gopay_wallets
        WHERE TRY_CAST(balance_raw AS DECIMAL(15,2)) IS NULL OR TRY_CAST(balance_raw AS DECIMAL(15,2)) < 0;
    """)

    # ------------------------------------------------------------------------
    # 6. ORDERS, LOGS & PAYMENTS -> data_prob + dwh.fact_goride_trips
    # ------------------------------------------------------------------------
    lake_conn.execute("""
        INSERT INTO data_prob (source_table, record_pk, raw_payload, error_category, error_reason)
        SELECT 'goride_orders', order_id, COALESCE(distance_km_raw,'') || '|' || COALESCE(estimated_fare_raw,'') || '|' || COALESCE(order_time_raw,''),
               'FORMAT_OR_NEGATIVE', 'Jarak/tarif negatif atau timestamp order tidak valid'
        FROM raw_goride_orders
        WHERE TRY_CAST(distance_km_raw AS DECIMAL(8,2)) IS NULL OR TRY_CAST(distance_km_raw AS DECIMAL(8,2)) <= 0
           OR TRY_CAST(estimated_fare_raw AS DECIMAL(15,2)) IS NULL OR TRY_CAST(estimated_fare_raw AS DECIMAL(15,2)) <= 0
           OR TRY_STRPTIME(order_time_raw, '%Y-%m-%d %H:%M:%S') IS NULL;

        INSERT INTO data_prob (source_table, record_pk, raw_payload, error_category, error_reason)
        SELECT 'order_status_logs', log_id, order_id || '|' || COALESCE(status_step,'') || '|' || COALESCE(event_time_raw,''),
               'FORMAT_ERROR', 'Status step tidak dikenal atau format event_time rusak'
        FROM raw_order_status_logs
        WHERE status_step NOT IN ('SEARCHING', 'DRIVER_ASSIGNED', 'PICKED_UP', 'COMPLETED', 'CANCELLED')
           OR TRY_STRPTIME(event_time_raw, '%Y-%m-%d %H:%M:%S') IS NULL;

        INSERT INTO data_prob (source_table, record_pk, raw_payload, error_category, error_reason)
        SELECT 'payments', payment_id, order_id || '|' || COALESCE(gross_amount_raw,'') || '|' || COALESCE(payment_method,''),
               'NEGATIVE_OR_MISSING', 'Nominal pembayaran negatif/rusak atau metode bayar kosong'
        FROM raw_payments
        WHERE TRY_CAST(gross_amount_raw AS DECIMAL(15,2)) IS NULL OR TRY_CAST(gross_amount_raw AS DECIMAL(15,2)) <= 0
           OR TRIM(COALESCE(payment_method, '')) = '';
    """)

    # Siapkan tabel bersih Orders, Agregasi Durasi dari Logs, dan Payments
    lake_conn.execute("""
        CREATE OR REPLACE TEMP TABLE clean_orders AS
        SELECT DISTINCT ON (order_id)
            order_id, rider_id, driver_id, vehicle_id, pickup_zone_id, dropoff_zone_id,
            TRY_CAST(distance_km_raw AS DECIMAL(8,2)) AS distance_km,
            order_status,
            TRY_STRPTIME(order_time_raw, '%Y-%m-%d %H:%M:%S') AS order_ts
        FROM raw_goride_orders
        WHERE TRY_CAST(distance_km_raw AS DECIMAL(8,2)) > 0
          AND TRY_CAST(estimated_fare_raw AS DECIMAL(15,2)) > 0
          AND TRY_STRPTIME(order_time_raw, '%Y-%m-%d %H:%M:%S') IS NOT NULL
        ORDER BY order_id, updated_at DESC;

        CREATE OR REPLACE TEMP TABLE agg_trip_duration AS
        SELECT
            order_id,
            COALESCE(DATEDIFF('minute',
                MIN(CASE WHEN status_step = 'PICKED_UP' THEN TRY_STRPTIME(event_time_raw, '%Y-%m-%d %H:%M:%S') END),
                MAX(CASE WHEN status_step IN ('COMPLETED', 'CANCELLED') THEN TRY_STRPTIME(event_time_raw, '%Y-%m-%d %H:%M:%S') END)
            ), 10) AS trip_duration_minutes
        FROM raw_order_status_logs
        WHERE TRY_STRPTIME(event_time_raw, '%Y-%m-%d %H:%M:%S') IS NOT NULL
        GROUP BY order_id;

        CREATE OR REPLACE TEMP TABLE clean_payments AS
        SELECT DISTINCT ON (order_id)
            order_id, COALESCE(NULLIF(TRIM(promo_code), ''), 'NONE') AS promo_code,
            TRIM(payment_method) AS payment_method, payment_status,
            TRY_CAST(gross_amount_raw AS DECIMAL(15,2)) AS gross_fare,
            COALESCE(TRY_CAST(discount_amount_raw AS DECIMAL(15,2)), 0) AS discount_amount,
            COALESCE(TRY_CAST(platform_fee_raw AS DECIMAL(15,2)), 0) AS platform_fee
        FROM raw_payments
        WHERE TRY_CAST(gross_amount_raw AS DECIMAL(15,2)) > 0
          AND TRIM(COALESCE(payment_method, '')) <> ''
        ORDER BY order_id, updated_at DESC;
    """)

    # Isi dim_date & dim_time secara otomatis
    lake_conn.execute("""
        INSERT OR IGNORE INTO dwh.dim_date (date_sk, full_date, day_name, is_weekend, month_num, month_name, quarter, year)
        SELECT DISTINCT
            CAST(STRFTIME(order_ts, '%Y%m%d') AS INTEGER),
            CAST(order_ts AS DATE),
            DAYNAME(order_ts),
            ISODOW(order_ts) IN (6, 7),
            MONTH(order_ts),
            MONTHNAME(order_ts),
            QUARTER(order_ts),
            YEAR(order_ts)
        FROM clean_orders;

        INSERT OR IGNORE INTO dwh.dim_time (time_sk, hour_of_day, time_period, is_peak_hour)
        SELECT DISTINCT
            HOUR(order_ts) AS hr,
            HOUR(order_ts),
            CASE 
                WHEN HOUR(order_ts) BETWEEN 6 AND 9 THEN 'Rush Hour Pagi'
                WHEN HOUR(order_ts) BETWEEN 16 AND 19 THEN 'Rush Hour Sore'
                WHEN HOUR(order_ts) BETWEEN 10 AND 15 THEN 'Siang'
                ELSE 'Malam / Dini Hari'
            END,
            HOUR(order_ts) IN (6,7,8,9,16,17,18,19)
        FROM clean_orders;
    """)

    # Muat ke TABEL FAKTA 1: fact_goride_trips
    lake_conn.execute("""
        INSERT OR IGNORE INTO dwh.fact_goride_trips (
            order_id, driver_sk, rider_sk, vehicle_sk, pickup_zone_sk, dropoff_zone_sk,
            promo_sk, date_sk, time_sk, payment_method, order_status, payment_status,
            distance_km, trip_duration_minutes, gross_fare, discount_amount,
            platform_fee, net_paid_by_rider, driver_net_income
        )
        SELECT
            o.order_id,
            d.driver_sk,
            r.rider_sk,
            v.vehicle_sk,
            zp.zone_sk,
            zd.zone_sk,
            COALESCE(pr.promo_sk, 1),
            CAST(STRFTIME(o.order_ts, '%Y%m%d') AS INTEGER),
            HOUR(o.order_ts),
            p.payment_method,
            o.order_status,
            p.payment_status,
            o.distance_km,
            COALESCE(dur.trip_duration_minutes, 10),
            p.gross_fare,
            p.discount_amount,
            p.platform_fee,
            GREATEST(p.gross_fare - p.discount_amount + p.platform_fee, 0) AS net_paid_by_rider,
            ROUND(p.gross_fare * 0.80, 2) AS driver_net_income
        FROM clean_orders o
        JOIN clean_payments p ON o.order_id = p.order_id
        LEFT JOIN agg_trip_duration dur ON o.order_id = dur.order_id
        JOIN dwh.dim_driver d ON o.driver_id = d.driver_id AND d.is_current = TRUE
        JOIN dwh.dim_rider r ON o.rider_id = r.rider_id AND r.is_current = TRUE
        JOIN dwh.dim_vehicle v ON o.vehicle_id = v.vehicle_id AND v.is_current = TRUE
        JOIN dwh.dim_zone zp ON o.pickup_zone_id = zp.zone_id
        JOIN dwh.dim_zone zd ON o.dropoff_zone_id = zd.zone_id
        LEFT JOIN dwh.dim_promo pr ON p.promo_code = pr.promo_code;
    """)

    # ------------------------------------------------------------------------
    # 7. REVIEWS -> data_prob + TABEL FAKTA 2: dwh.fact_trip_ratings
    # ------------------------------------------------------------------------
    lake_conn.execute("""
        INSERT INTO data_prob (source_table, record_pk, raw_payload, error_category, error_reason)
        SELECT 'trip_ratings_reviews', review_id, order_id || '|' || COALESCE(rating_score_raw,''),
               'OUT_OF_RANGE', 'Skor rating di luar skala 1 s/d 5 atau non-numerik'
        FROM raw_trip_ratings_reviews
        WHERE TRY_CAST(rating_score_raw AS INTEGER) IS NULL
           OR TRY_CAST(rating_score_raw AS INTEGER) NOT BETWEEN 1 AND 5;

        INSERT OR IGNORE INTO dwh.fact_trip_ratings (
            review_id, order_id, driver_sk, rider_sk, date_sk,
            rating_score, feedback_tag, is_positive_review
        )
        SELECT DISTINCT ON (rev.review_id)
            rev.review_id,
            rev.order_id,
            d.driver_sk,
            r.rider_sk,
            CAST(STRFTIME(TRY_CAST(rev.updated_at AS TIMESTAMP), '%Y%m%d') AS INTEGER),
            TRY_CAST(rev.rating_score_raw AS INTEGER) AS rating_score,
            rev.feedback_tag,
            TRY_CAST(rev.rating_score_raw AS INTEGER) >= 4
        FROM raw_trip_ratings_reviews rev
        JOIN dwh.dim_driver d ON rev.driver_id = d.driver_id AND d.is_current = TRUE
        JOIN dwh.dim_rider r ON rev.rider_id = r.rider_id AND r.is_current = TRUE
        WHERE TRY_CAST(rev.rating_score_raw AS INTEGER) BETWEEN 1 AND 5;
    """)

    # Bersihkan seluruh tabel staging raw_* agar tarikan incremental berikutnya tidak menduplikasi proses
    for tbl in TABLE_COLUMNS.keys():
        lake_conn.execute(f"DELETE FROM raw_{tbl};")

    # Export ke format Parquet untuk langsung dibaca PowerBI
    os.makedirs(EXPORT_DIR, exist_ok=True)
    dwh_tables = ["dim_driver", "dim_rider", "dim_vehicle", "dim_zone", "dim_promo", "dim_date", "dim_time", "fact_goride_trips", "fact_trip_ratings"]
    for tbl in dwh_tables:
        lake_conn.execute(f"COPY dwh.{tbl} TO '{EXPORT_DIR}/{tbl}.parquet' (FORMAT PARQUET);")
    lake_conn.execute(f"COPY data_prob TO '{EXPORT_DIR}/data_prob.parquet' (FORMAT PARQUET);")

    f_trips = lake_conn.execute("SELECT COUNT(*) FROM dwh.fact_goride_trips").fetchone()[0]
    f_ratings = lake_conn.execute("SELECT COUNT(*) FROM dwh.fact_trip_ratings").fetchone()[0]
    prob_cnt = lake_conn.execute("SELECT COUNT(*) FROM data_prob").fetchone()[0]
    print(f"  -> Fakta Perjalanan (fact_goride_trips) : {f_trips:,} baris")
    print(f"  -> Fakta Rating (fact_trip_ratings)     : {f_ratings:,} baris")
    print(f"  -> Karantina Sampah (data_prob)         : {prob_cnt:,} baris")
    print(f"  -> File Parquet PowerBI tersimpan di    : ./{EXPORT_DIR}/")

if __name__ == "__main__":
    crdb = psycopg2.connect(**CRDB_CONFIG)
    lake = duckdb.connect(LAKE_DB)
    extract_incremental_all(crdb, lake)
    run_etlt_galaxy_schema(lake)
    crdb.close()
    lake.close()