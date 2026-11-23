-- ============================================================================
-- 1. SETUP DATABASE & MULTI-REGION LOCALITY
-- ============================================================================
CREATE DATABASE IF NOT EXISTS goride_oltp;
USE goride_oltp;

ALTER DATABASE goride_oltp SET PRIMARY REGION "jabodetabek";
ALTER DATABASE goride_oltp ADD REGION "jatim";
ALTER DATABASE goride_oltp ADD REGION "sulawesi";

-- ============================================================================
-- 2. TABEL REFERENSI GLOBAL (REPLICATED KE SEMUA NODE)
-- ============================================================================

-- Tabel 1: Master Zona & Tarif Dasar Wilayah
CREATE TABLE service_zones (
    zone_id STRING PRIMARY KEY,
    region_name STRING NOT NULL,         -- jabodetabek, jatim, sulawesi
    city_name STRING NOT NULL,
    zone_name STRING NOT NULL,           -- Stasiun Sudirman, Blok M, Gubeng, Losari, dll.
    base_fare_per_km DECIMAL(10,2) NOT NULL,
    minimum_fare DECIMAL(10,2) NOT NULL,
    updated_at TIMESTAMPTZ DEFAULT now(),
    INDEX idx_zones_updated (updated_at)
) LOCALITY GLOBAL;

-- Tabel 2: Master Promo & Voucher Go-Ride
CREATE TABLE promo_vouchers (
    promo_code STRING PRIMARY KEY,
    promo_name STRING NOT NULL,
    discount_type STRING NOT NULL,       -- PERCENTAGE, FIXED_AMOUNT
    discount_value DECIMAL(10,2) NOT NULL,
    max_discount DECIMAL(10,2) NOT NULL,
    valid_until TIMESTAMPTZ NOT NULL,
    updated_at TIMESTAMPTZ DEFAULT now(),
    INDEX idx_promo_updated (updated_at)
) LOCALITY GLOBAL;

-- ============================================================================
-- 3. MODUL USER & ARMADA (REGIONAL BY ROW - TARGET >= 1 JUTA BARIS/TABEL)
-- ============================================================================

-- Tabel 3: Penumpang (Riders)
CREATE TABLE riders (
    rider_id STRING PRIMARY KEY,
    full_name STRING NOT NULL,
    phone STRING,
    email STRING,
    city STRING,
    goclub_tier STRING,                  -- Warga, Bos, Juragan, Anak Sultan
    region crdb_internal_region NOT NULL,
    created_at TIMESTAMPTZ DEFAULT now(),
    updated_at TIMESTAMPTZ DEFAULT now(),
    INDEX idx_riders_updated (updated_at)
) LOCALITY REGIONAL BY ROW AS region;

-- Tabel 4: Mitra Pengemudi (Drivers)
CREATE TABLE drivers (
    driver_id STRING PRIMARY KEY,
    driver_name STRING NOT NULL,
    phone STRING,
    sim_c_number STRING,
    home_city STRING,
    driver_tier STRING,                  -- Reguler, Jawara, Prioritas
    account_status STRING,               -- Active, Suspended
    region crdb_internal_region NOT NULL,
    joined_at TIMESTAMPTZ DEFAULT now(),
    updated_at TIMESTAMPTZ DEFAULT now(),
    INDEX idx_drivers_updated (updated_at)
) LOCALITY REGIONAL BY ROW AS region;

-- Tabel 5: Kendaraan Mitra (1 Driver bisa memiliki riwayat ganti kendaraan)
CREATE TABLE driver_vehicles (
    vehicle_id STRING PRIMARY KEY,
    driver_id STRING NOT NULL,
    vehicle_plate STRING,
    vehicle_brand STRING,                -- Honda Beat, Yamaha NMAX, Honda Vario, dll.
    vehicle_color STRING,
    manufacture_year_raw STRING,         -- STRING untuk menampung input ngawur
    is_active BOOLEAN DEFAULT TRUE,
    region crdb_internal_region NOT NULL,
    updated_at TIMESTAMPTZ DEFAULT now(),
    INDEX idx_vehicles_driver (driver_id),
    INDEX idx_vehicles_updated (updated_at)
) LOCALITY REGIONAL BY ROW AS region;

-- Tabel 6: Dompet Digital GoPay (Penumpang & Saldo Deposit Driver)
CREATE TABLE gopay_wallets (
    wallet_id STRING PRIMARY KEY,
    owner_id STRING NOT NULL,            -- Merujuk ke rider_id atau driver_id
    owner_type STRING NOT NULL,          -- RIDER, DRIVER
    balance_raw STRING,                  -- STRING untuk simulasi saldo negatif/rusak
    wallet_status STRING,                -- ACTIVE, FROZEN
    region crdb_internal_region NOT NULL,
    updated_at TIMESTAMPTZ DEFAULT now(),
    INDEX idx_wallets_owner (owner_id),
    INDEX idx_wallets_updated (updated_at)
) LOCALITY REGIONAL BY ROW AS region;

-- ============================================================================
-- 4. MODUL CORE TRIP & LOGS (REGIONAL BY ROW - TARGET >= 1 JUTA BARIS/TABEL)
-- ============================================================================

-- Tabel 7: Transaksi Pemesanan Utama Go-Ride
CREATE TABLE goride_orders (
    order_id STRING PRIMARY KEY,
    rider_id STRING NOT NULL,
    driver_id STRING NOT NULL,
    vehicle_id STRING NOT NULL,
    pickup_zone_id STRING NOT NULL,
    dropoff_zone_id STRING NOT NULL,
    distance_km_raw STRING,              -- STRING: menampung jarak negatif/teks
    estimated_fare_raw STRING,           -- STRING: menampung tarif negatif/teks
    surge_multiplier_raw STRING,         -- STRING: 1.0, 1.2, 1.5, atau rusak
    order_status STRING,                 -- COMPLETED, CANCELLED_BY_RIDER, CANCELLED_BY_DRIVER
    order_time_raw STRING,               -- STRING: menampung format tanggal invalid
    region crdb_internal_region NOT NULL,
    updated_at TIMESTAMPTZ DEFAULT now(),
    INDEX idx_orders_updated (updated_at),
    INDEX idx_orders_rider (rider_id),
    INDEX idx_orders_driver (driver_id)
) LOCALITY REGIONAL BY ROW AS region;

-- Tabel 8: Log Perubahan Status Order (High-Concurrency Event Log)
CREATE TABLE order_status_logs (
    log_id STRING PRIMARY KEY,
    order_id STRING NOT NULL,
    status_step STRING NOT NULL,         -- SEARCHING, DRIVER_ASSIGNED, PICKED_UP, COMPLETED, CANCELLED
    event_time_raw STRING,               -- STRING: menampung timestamp rusak
    actor_role STRING,                   -- SYSTEM, DRIVER, RIDER
    region crdb_internal_region NOT NULL,
    updated_at TIMESTAMPTZ DEFAULT now(),
    INDEX idx_logs_order (order_id),
    INDEX idx_logs_updated (updated_at)
) LOCALITY REGIONAL BY ROW AS region;

-- ============================================================================
-- 5. MODUL PEMBAYARAN & ULASAN (REGIONAL BY ROW - TARGET >= 1 JUTA BARIS/TABEL)
-- ============================================================================

-- Tabel 9: Transaksi Pembayaran & Bagi Hasil
CREATE TABLE payments (
    payment_id STRING PRIMARY KEY,
    order_id STRING NOT NULL,
    wallet_id STRING,
    promo_code STRING,
    payment_method STRING,               -- GoPay, Tunai, GoPayLater
    gross_amount_raw STRING,             -- STRING: tarif kotor sebelum diskon
    discount_amount_raw STRING,          -- STRING: potongan promo
    platform_fee_raw STRING,             -- STRING: biaya jasa aplikasi Gojek
    payment_status STRING,               -- PAID, FAILED, REFUNDED
    paid_at_raw STRING,
    region crdb_internal_region NOT NULL,
    updated_at TIMESTAMPTZ DEFAULT now(),
    INDEX idx_payments_order (order_id),
    INDEX idx_payments_updated (updated_at)
) LOCALITY REGIONAL BY ROW AS region;

-- Tabel 10: Ulasan & Rating Perjalanan
CREATE TABLE trip_ratings_reviews (
    review_id STRING PRIMARY KEY,
    order_id STRING NOT NULL,
    rider_id STRING NOT NULL,
    driver_id STRING NOT NULL,
    rating_score_raw STRING,             -- STRING: menampung rating ngawur (-5, 99, teks)
    feedback_tag STRING,                 -- Ramah, Berkendara Aman, Motor Bersih, Ngebut, dll.
    review_comment STRING,
    region crdb_internal_region NOT NULL,
    updated_at TIMESTAMPTZ DEFAULT now(),
    INDEX idx_reviews_order (order_id),
    INDEX idx_reviews_updated (updated_at)
) LOCALITY REGIONAL BY ROW AS region;

-- ============================================================================
-- 6. IMPLEMENTASI RBAC (ROLE-BASED ACCESS CONTROL)
-- ============================================================================
CREATE ROLE IF NOT EXISTS role_goride_app;
CREATE ROLE IF NOT EXISTS role_etl_pipeline;
CREATE ROLE IF NOT EXISTS role_dba_admin;

CREATE USER IF NOT EXISTS app_goride WITH PASSWORD 'GorideApp2026!';
CREATE USER IF NOT EXISTS etl_reader WITH PASSWORD 'EtlReader2026!';
CREATE USER IF NOT EXISTS dba_goride WITH PASSWORD 'DbaGoride2026!';

-- App UI/Seeder hanya berhak CRUD transaksi, dilarang mengubah struktur tabel
GRANT CONNECT ON DATABASE goride_oltp TO role_goride_app;
GRANT USAGE ON SCHEMA public TO role_goride_app;
GRANT SELECT, INSERT, UPDATE ON ALL TABLES IN SCHEMA public TO role_goride_app;
GRANT role_goride_app TO app_goride;

-- ETL Pipeline murni Read-Only
GRANT CONNECT ON DATABASE goride_oltp TO role_etl_pipeline;
GRANT USAGE ON SCHEMA public TO role_etl_pipeline;
GRANT SELECT ON ALL TABLES IN SCHEMA public TO role_etl_pipeline;
GRANT role_etl_pipeline TO etl_reader;

-- DBA Admin
GRANT ALL ON DATABASE goride_oltp TO role_dba_admin;
GRANT role_dba_admin TO dba_goride;