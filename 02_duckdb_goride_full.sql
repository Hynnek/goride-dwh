-- ============================================================================
-- BAGIAN A: JALANKAN DI 'datalake.duckdb' (DATA LAKE / SWAMP + KARANTINA)
-- ============================================================================

-- 1. Watermark Penarikan Incremental untuk ke-10 Tabel OLTP
CREATE TABLE IF NOT EXISTS etl_watermark (
    table_name VARCHAR PRIMARY KEY,
    last_updated_at TIMESTAMP
);

INSERT OR IGNORE INTO etl_watermark VALUES 
    ('service_zones', '1970-01-01 00:00:00'),
    ('promo_vouchers', '1970-01-01 00:00:00'),
    ('riders', '1970-01-01 00:00:00'),
    ('drivers', '1970-01-01 00:00:00'),
    ('driver_vehicles', '1970-01-01 00:00:00'),
    ('gopay_wallets', '1970-01-01 00:00:00'),
    ('goride_orders', '1970-01-01 00:00:00'),
    ('order_status_logs', '1970-01-01 00:00:00'),
    ('payments', '1970-01-01 00:00:00'),
    ('trip_ratings_reviews', '1970-01-01 00:00:00');

-- 2. Tabel Raw / Data Swamp (Menampung seluruh data hasil tarikan tanpa filter)
CREATE TABLE IF NOT EXISTS raw_service_zones (
    zone_id VARCHAR, region_name VARCHAR, city_name VARCHAR, zone_name VARCHAR,
    base_fare_per_km VARCHAR, minimum_fare VARCHAR, updated_at TIMESTAMP, ingested_at TIMESTAMP DEFAULT current_timestamp
);

CREATE TABLE IF NOT EXISTS raw_promo_vouchers (
    promo_code VARCHAR, promo_name VARCHAR, discount_type VARCHAR, discount_value VARCHAR,
    max_discount VARCHAR, valid_until VARCHAR, updated_at TIMESTAMP, ingested_at TIMESTAMP DEFAULT current_timestamp
);

CREATE TABLE IF NOT EXISTS raw_riders (
    rider_id VARCHAR, full_name VARCHAR, phone VARCHAR, email VARCHAR, city VARCHAR,
    goclub_tier VARCHAR, region VARCHAR, created_at TIMESTAMP, updated_at TIMESTAMP, ingested_at TIMESTAMP DEFAULT current_timestamp
);

CREATE TABLE IF NOT EXISTS raw_drivers (
    driver_id VARCHAR, driver_name VARCHAR, phone VARCHAR, sim_c_number VARCHAR, home_city VARCHAR,
    driver_tier VARCHAR, account_status VARCHAR, region VARCHAR, joined_at TIMESTAMP, updated_at TIMESTAMP, ingested_at TIMESTAMP DEFAULT current_timestamp
);

CREATE TABLE IF NOT EXISTS raw_driver_vehicles (
    vehicle_id VARCHAR, driver_id VARCHAR, vehicle_plate VARCHAR, vehicle_brand VARCHAR,
    vehicle_color VARCHAR, manufacture_year_raw VARCHAR, is_active VARCHAR, region VARCHAR, updated_at TIMESTAMP, ingested_at TIMESTAMP DEFAULT current_timestamp
);

CREATE TABLE IF NOT EXISTS raw_gopay_wallets (
    wallet_id VARCHAR, owner_id VARCHAR, owner_type VARCHAR, balance_raw VARCHAR,
    wallet_status VARCHAR, region VARCHAR, updated_at TIMESTAMP, ingested_at TIMESTAMP DEFAULT current_timestamp
);

CREATE TABLE IF NOT EXISTS raw_goride_orders (
    order_id VARCHAR, rider_id VARCHAR, driver_id VARCHAR, vehicle_id VARCHAR,
    pickup_zone_id VARCHAR, dropoff_zone_id VARCHAR, distance_km_raw VARCHAR,
    estimated_fare_raw VARCHAR, surge_multiplier_raw VARCHAR, order_status VARCHAR,
    order_time_raw VARCHAR, region VARCHAR, updated_at TIMESTAMP, ingested_at TIMESTAMP DEFAULT current_timestamp
);

CREATE TABLE IF NOT EXISTS raw_order_status_logs (
    log_id VARCHAR, order_id VARCHAR, status_step VARCHAR, event_time_raw VARCHAR,
    actor_role VARCHAR, region VARCHAR, updated_at TIMESTAMP, ingested_at TIMESTAMP DEFAULT current_timestamp
);

CREATE TABLE IF NOT EXISTS raw_payments (
    payment_id VARCHAR, order_id VARCHAR, wallet_id VARCHAR, promo_code VARCHAR,
    payment_method VARCHAR, gross_amount_raw VARCHAR, discount_amount_raw VARCHAR,
    platform_fee_raw VARCHAR, payment_status VARCHAR, paid_at_raw VARCHAR,
    region VARCHAR, updated_at TIMESTAMP, ingested_at TIMESTAMP DEFAULT current_timestamp
);

CREATE TABLE IF NOT EXISTS raw_trip_ratings_reviews (
    review_id VARCHAR, order_id VARCHAR, rider_id VARCHAR, driver_id VARCHAR,
    rating_score_raw VARCHAR, feedback_tag VARCHAR, review_comment VARCHAR,
    region VARCHAR, updated_at TIMESTAMP, ingested_at TIMESTAMP DEFAULT current_timestamp
);

-- 3. Tabel Karantina Data Sampah (Sesuai diagram papan tulis: data_prob)
CREATE SEQUENCE IF NOT EXISTS seq_prob_id START 1;
CREATE TABLE IF NOT EXISTS data_prob (
    prob_id BIGINT PRIMARY KEY DEFAULT nextval('seq_prob_id'),
    source_table VARCHAR,
    record_pk VARCHAR,
    raw_payload VARCHAR,
    error_category VARCHAR,              -- FORMAT_ERROR, NEGATIVE_VALUE, OUT_OF_RANGE, MISSING_VALUE
    error_reason VARCHAR,
    detected_at TIMESTAMP DEFAULT current_timestamp
);


-- ============================================================================
-- BAGIAN B: JALANKAN DI 'dwh_goride.duckdb' (STAR / GALAXY SCHEMA + SCD 2 & 6)
-- ============================================================================

CREATE SEQUENCE IF NOT EXISTS seq_driver_sk START 1;
CREATE SEQUENCE IF NOT EXISTS seq_rider_sk START 1;
CREATE SEQUENCE IF NOT EXISTS seq_vehicle_sk START 1;
CREATE SEQUENCE IF NOT EXISTS seq_zone_sk START 1;
CREATE SEQUENCE IF NOT EXISTS seq_promo_sk START 1;
CREATE SEQUENCE IF NOT EXISTS seq_trip_sk START 1;
CREATE SEQUENCE IF NOT EXISTS seq_rating_sk START 1;

-- 1. Dimensi Mitra Driver (SCD Type 6: Hybrid Type 1 + Type 2 + Type 3)
CREATE TABLE IF NOT EXISTS dim_driver (
    driver_sk BIGINT PRIMARY KEY DEFAULT nextval('seq_driver_sk'),
    driver_id VARCHAR NOT NULL,          -- Natural Key
    driver_name VARCHAR,
    current_city VARCHAR,                -- SCD Type 1 (Kota terbaru)
    historical_city VARCHAR,             -- SCD Type 2 (Kota saat transaksi terjadi)
    previous_city VARCHAR,               -- SCD Type 3 (Kota sebelum pindah)
    current_tier VARCHAR,                -- SCD Type 1 (Tier terbaru: Reguler/Jawara/Prioritas)
    historical_tier VARCHAR,             -- SCD Type 2 (Tier historis)
    previous_tier VARCHAR,               -- SCD Type 3 (Tier sebelumnya)
    account_status VARCHAR,
    effective_date TIMESTAMP NOT NULL,
    end_date TIMESTAMP,
    is_current BOOLEAN NOT NULL
);

-- 2. Dimensi Penumpang (SCD Type 2: Melacak riwayat kota & kenaikan tier GoClub)
CREATE TABLE IF NOT EXISTS dim_rider (
    rider_sk BIGINT PRIMARY KEY DEFAULT nextval('seq_rider_sk'),
    rider_id VARCHAR NOT NULL,
    full_name VARCHAR,
    city VARCHAR,
    goclub_tier VARCHAR,                 -- Warga -> Bos -> Juragan -> Anak Sultan
    effective_date TIMESTAMP NOT NULL,
    end_date TIMESTAMP,
    is_current BOOLEAN NOT NULL
);

-- 3. Dimensi Kendaraan Mitra (SCD Type 2: Melacak riwayat ganti motor/plat nomor)
CREATE TABLE IF NOT EXISTS dim_vehicle (
    vehicle_sk BIGINT PRIMARY KEY DEFAULT nextval('seq_vehicle_sk'),
    vehicle_id VARCHAR NOT NULL,
    driver_id VARCHAR NOT NULL,
    vehicle_plate VARCHAR,
    vehicle_brand VARCHAR,
    vehicle_color VARCHAR,
    manufacture_year INTEGER,
    effective_date TIMESTAMP NOT NULL,
    end_date TIMESTAMP,
    is_current BOOLEAN NOT NULL
);

-- 4. Dimensi Zona Wilayah
CREATE TABLE IF NOT EXISTS dim_zone (
    zone_sk INTEGER PRIMARY KEY DEFAULT nextval('seq_zone_sk'),
    zone_id VARCHAR UNIQUE,
    region_name VARCHAR,
    city_name VARCHAR,
    zone_name VARCHAR,
    base_fare_per_km DECIMAL(10,2)
);

-- 5. Dimensi Promo & Voucher
CREATE TABLE IF NOT EXISTS dim_promo (
    promo_sk INTEGER PRIMARY KEY DEFAULT nextval('seq_promo_sk'),
    promo_code VARCHAR UNIQUE,
    promo_name VARCHAR,
    discount_type VARCHAR,
    discount_value DECIMAL(10,2)
);

-- 6. Dimensi Tanggal
CREATE TABLE IF NOT EXISTS dim_date (
    date_sk INTEGER PRIMARY KEY,         -- YYYYMMDD
    full_date DATE UNIQUE,
    day_name VARCHAR,
    is_weekend BOOLEAN,
    month_num INTEGER,
    month_name VARCHAR,
    quarter INTEGER,
    year INTEGER
);

-- 7. Dimensi Jam / Waktu Operasional (Untuk analisis Rush Hour Go-Ride)
CREATE TABLE IF NOT EXISTS dim_time (
    time_sk INTEGER PRIMARY KEY,         -- 0 s/d 23 (Jam)
    hour_of_day INTEGER,
    time_period VARCHAR,                 -- Dini Hari, Rush Hour Pagi, Siang, Rush Hour Sore, Malam
    is_peak_hour BOOLEAN
);

-- 8. TABEL FAKTA 1: Fakta Perjalanan & Keuangan Go-Ride
CREATE TABLE IF NOT EXISTS fact_goride_trips (
    trip_sk BIGINT PRIMARY KEY DEFAULT nextval('seq_trip_sk'),
    order_id VARCHAR UNIQUE,
    driver_sk BIGINT REFERENCES dim_driver(driver_sk),
    rider_sk BIGINT REFERENCES dim_rider(rider_sk),
    vehicle_sk BIGINT REFERENCES dim_vehicle(vehicle_sk),
    pickup_zone_sk INTEGER REFERENCES dim_zone(zone_sk),
    dropoff_zone_sk INTEGER REFERENCES dim_zone(zone_sk),
    promo_sk INTEGER REFERENCES dim_promo(promo_sk),
    date_sk INTEGER REFERENCES dim_date(date_sk),
    time_sk INTEGER REFERENCES dim_time(time_sk),
    payment_method VARCHAR,
    order_status VARCHAR,
    payment_status VARCHAR,
    distance_km DECIMAL(8,2),
    trip_duration_minutes INTEGER,       -- Dihitung dari selisih log PICKED_UP ke COMPLETED
    gross_fare DECIMAL(15,2),
    discount_amount DECIMAL(15,2),
    platform_fee DECIMAL(15,2),
    net_paid_by_rider DECIMAL(15,2),
    driver_net_income DECIMAL(15,2)
);

-- 9. TABEL FAKTA 2: Fakta Kualitas Layanan & Kepuasan Pelanggan (Factless / Rating Fact)
CREATE TABLE IF NOT EXISTS fact_trip_ratings (
    rating_sk BIGINT PRIMARY KEY DEFAULT nextval('seq_rating_sk'),
    review_id VARCHAR UNIQUE,
    order_id VARCHAR,
    driver_sk BIGINT REFERENCES dim_driver(driver_sk),
    rider_sk BIGINT REFERENCES dim_rider(rider_sk),
    date_sk INTEGER REFERENCES dim_date(date_sk),
    rating_score INTEGER,                -- Skala 1 - 5
    feedback_tag VARCHAR,
    is_positive_review BOOLEAN           -- TRUE jika rating >= 4
);