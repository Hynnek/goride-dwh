import io
import csv
import random
from datetime import datetime, timedelta
import psycopg2

# Koneksi TLS terenkripsi menggunakan user RBAC aplikasi (tanpa --insecure)
DB_CONFIG = {
    "host": "localhost",
    "port": 26257,
    "dbname": "goride_oltp",
    "user": "app_goride",
    "password": "GorideApp2026!",
    "sslmode": "verify-full",
    "sslrootcert": "certs/ca.crt",
    "sslcert": "certs/client.app_goride.crt",
    "sslkey": "certs/client.app_goride.key",
}

TOTAL_MAIN_ROWS = 1_000_000   # Target 1 juta baris per tabel utama
BATCH_SIZE = 100_000
DIRTY_RATE = 0.05             # 5% data sampah ("orang rese")

REGIONS_LIST = ["jabodetabek", "jatim", "sulawesi"]
REGION_DATA = {
    "jabodetabek": {
        "cities": ["Jakarta Selatan", "Jakarta Pusat", "Tangerang", "Bekasi", "Depok"],
        "zones": ["Stasiun Sudirman", "Blok M", "Grand Indonesia", "SCBD", "Stasiun Bogor", "BSD City", "Kelapa Gading", "Stasiun Gambir", "Pondok Indah", "Cawang"],
        "plate_prefix": "B",
        "base_km": 3200.00,
        "min_fare": 10000.00
    },
    "jatim": {
        "cities": ["Surabaya", "Sidoarjo", "Gresik", "Malang"],
        "zones": ["Stasiun Gubeng", "Tunjungan Plaza", "Bandara Juanda", "ITS Sukolilo", "Pakuwon Mall", "Royal Plaza", "Bungurasih", "Kenjeran", "Darmo", "Rungkut"],
        "plate_prefix": "L",
        "base_km": 2800.00,
        "min_fare": 9000.00
    },
    "sulawesi": {
        "cities": ["Makassar", "Gowa", "Maros"],
        "zones": ["Pantai Losari", "Trans Studio Makassar", "Bandara Hasanuddin", "Panakkukang", "Pelabuhan Soekarno", "Universitas Hasanuddin", "Sungguminasa", "Biringkanaya", "Rappocini", "Tamalanrea"],
        "plate_prefix": "DD",
        "base_km": 2600.00,
        "min_fare": 8500.00
    }
}

FIRST_NAMES = ["Budi", "Siti", "Agus", "Rina", "Andi", "Dewi", "Rizky", "Putri", "Fajar", "Nadia", "Hendra", "Wulan", "Dimas", "Tari"]
LAST_NAMES = ["Santoso", "Wijaya", "Pratama", "Kusuma", "Saputra", "Lestari", "Hidayat", "Ramadhan", "Siregar", "Nugroho", "Halim", "Permana"]
BRANDS = ["Honda Beat", "Honda Vario 160", "Yamaha NMAX", "Yamaha Mio M3", "Honda Scoopy", "Yamaha Aerox"]
COLORS = ["Hitam", "Putih", "Merah", "Biru", "Silver"]
PAYMENTS = ["GoPay", "Tunai", "GoPayLater"]
PROMO_CODES = ["NONE", "NONE", "NONE", "GORIDEHEMAT", "PASTIPROMO", "GAJIAN10"]
FEEDBACK_POS = ["Ramah", "Berkendara Aman", "Motor Bersih", "Tepat Waktu", "Hafal Rute"]
FEEDBACK_NEG = ["Ngebut", "Helm Bau", "Kurang Ramah", "Salah Jalan"]

def copy_batch(cursor, table_name, columns, rows):
    buffer = io.StringIO()
    writer = csv.writer(buffer)
    writer.writerows(rows)
    buffer.seek(0)
    cols_str = ", ".join(columns)
    cursor.copy_expert(f"COPY {table_name} ({cols_str}) FROM STDIN WITH (FORMAT CSV)", buffer)

def get_order_deterministic(i):
    """Menghasilkan atribut konsisten untuk order ke-i agar relasi Orders, Logs, Payments, dan Reviews sinkron."""
    region_idx = i % 3
    region = REGIONS_LIST[region_idx]
    
    # Pilih rider_num dan driver_num di region yang sama (memenuhi syarat region_idx)
    rider_num = ((i * 7 + 3) % (TOTAL_MAIN_ROWS // 3)) * 3 + region_idx
    if rider_num == 0:
        rider_num = 3
    driver_num = ((i * 13 + 5) % (TOTAL_MAIN_ROWS // 3)) * 3 + region_idx
    if driver_num == 0:
        driver_num = 3

    order_dt = datetime(2026, 2, 1) + timedelta(seconds=i * 12)
    dist = round(1.5 + ((i * 17) % 185) / 10.0, 2)  # 1.5 - 20.0 km
    surge = [1.0, 1.0, 1.0, 1.2, 1.5][i % 5]
    base_km = REGION_DATA[region]["base_km"]
    est_fare = int(round((dist * base_km + 4000) * surge, -2))
    duration_mins = max(5, int(dist * 2.5))
    promo = PROMO_CODES[i % len(PROMO_CODES)]
    pay_method = PAYMENTS[i % len(PAYMENTS)]
    is_cancelled = (i % 10 == 0)  # 10% order dibatalkan
    
    return {
        "region_idx": region_idx,
        "region": region,
        "rider_id": f"RDR-{rider_num:07d}",
        "driver_id": f"DRV-{driver_num:07d}",
        "vehicle_id": f"VEH-{driver_num:07d}",
        "order_dt": order_dt,
        "dist": dist,
        "surge": surge,
        "est_fare": est_fare,
        "duration_mins": duration_mins,
        "promo": promo,
        "pay_method": pay_method,
        "is_cancelled": is_cancelled
    }

# ============================================================================
# 1. SEED TABEL REFERENSI GLOBAL (service_zones & promo_vouchers)
# ============================================================================
def seed_reference_tables(conn):
    print("[1/10 & 2/10] Mengisi tabel referensi global (service_zones & promo_vouchers)...")
    now_ts = datetime(2026, 1, 1).isoformat()
    zone_rows = []
    zone_counter = 1
    for reg in REGIONS_LIST:
        info = REGION_DATA[reg]
        for idx, zname in enumerate(info["zones"]):
            city = info["cities"][idx % len(info["cities"])]
            zone_rows.append([f"ZONE-{zone_counter:03d}", reg, city, zname, info["base_km"], info["min_fare"], now_ts])
            zone_counter += 1

    promo_rows = [
        ["NONE", "Tanpa Promo", "FIXED_AMOUNT", 0, 0, "2027-12-31T23:59:59+00:00", now_ts],
        ["GORIDEHEMAT", "GoRide Hemat Harian", "FIXED_AMOUNT", 3000, 3000, "2026-12-31T23:59:59+00:00", now_ts],
        ["PASTIPROMO", "Diskon Pasti 20%", "PERCENTAGE", 20, 8000, "2026-12-31T23:59:59+00:00", now_ts],
        ["GAJIAN10", "Promo Gajian 10rb", "FIXED_AMOUNT", 10000, 10000, "2026-12-31T23:59:59+00:00", now_ts],
        ["JAWARA5K", "Voucher Mitra Jawara", "FIXED_AMOUNT", 5000, 5000, "2026-12-31T23:59:59+00:00", now_ts],
        ["SULTAN20", "Diskon GoClub Anak Sultan", "PERCENTAGE", 25, 15000, "2026-12-31T23:59:59+00:00", now_ts],
    ]

    with conn.cursor() as cur:
        copy_batch(cur, "service_zones", ["zone_id", "region_name", "city_name", "zone_name", "base_fare_per_km", "minimum_fare", "updated_at"], zone_rows)
        copy_batch(cur, "promo_vouchers", ["promo_code", "promo_name", "discount_type", "discount_value", "max_discount", "valid_until", "updated_at"], promo_rows)
    conn.commit()
    print(f"  -> Selesai: {len(zone_rows)} zona & {len(promo_rows)} promo.")

# ============================================================================
# 2. SEED MODUL USER & ARMADA (riders, drivers, driver_vehicles, gopay_wallets)
# ============================================================================
def seed_riders(conn):
    print("\n[3/10] Mengisi 1.000.000 baris ke tabel riders...")
    cols = ["rider_id", "full_name", "phone", "email", "city", "goclub_tier", "region", "created_at", "updated_at"]
    base_ts = datetime(2026, 1, 1)
    with conn.cursor() as cur:
        for start in range(1, TOTAL_MAIN_ROWS + 1, BATCH_SIZE):
            batch = []
            for i in range(start, start + BATCH_SIZE):
                reg = REGIONS_LIST[i % 3]
                city = random.choice(REGION_DATA[reg]["cities"])
                name = f"{random.choice(FIRST_NAMES)} {random.choice(LAST_NAMES)}"
                ts = (base_ts + timedelta(seconds=i)).isoformat()
                
                if random.random() < DIRTY_RATE:
                    email = f"rider{i}_invalid_email.com"
                    phone = "0812-NGACO-99"
                else:
                    email = f"rider{i}@gojekuser.id"
                    phone = f"0812{random.randint(10000000, 99999999)}"
                
                tier = random.choice(["Warga", "Warga", "Bos", "Juragan", "Anak Sultan"])
                batch.append([f"RDR-{i:07d}", name, phone, email, city, tier, reg, ts, ts])
            copy_batch(cur, "riders", cols, batch)
            conn.commit()
            print(f"  -> riders: {start + BATCH_SIZE - 1:,} / {TOTAL_MAIN_ROWS:,}")

def seed_drivers_and_vehicles(conn):
    print("\n[4/10 & 5/10] Mengisi 1.000.000 baris ke tabel drivers & driver_vehicles...")
    d_cols = ["driver_id", "driver_name", "phone", "sim_c_number", "home_city", "driver_tier", "account_status", "region", "joined_at", "updated_at"]
    v_cols = ["vehicle_id", "driver_id", "vehicle_plate", "vehicle_brand", "vehicle_color", "manufacture_year_raw", "is_active", "region", "updated_at"]
    base_ts = datetime(2026, 1, 1)
    
    with conn.cursor() as cur:
        for start in range(1, TOTAL_MAIN_ROWS + 1, BATCH_SIZE):
            d_batch, v_batch = [], []
            for i in range(start, start + BATCH_SIZE):
                reg = REGIONS_LIST[i % 3]
                info = REGION_DATA[reg]
                city = random.choice(info["cities"])
                name = f"{random.choice(FIRST_NAMES)} {random.choice(LAST_NAMES)}"
                ts = (base_ts + timedelta(seconds=i)).isoformat()
                
                # Driver (5% kotor)
                if random.random() < DIRTY_RATE:
                    sim_c = ""
                    status = "BANNED_INVALID"
                else:
                    sim_c = f"SIMC-{i:09d}"
                    status = "Active"
                
                tier = random.choice(["Reguler", "Reguler", "Jawara", "Prioritas"])
                d_batch.append([f"DRV-{i:07d}", name, f"0857{random.randint(10000000, 99999999)}", sim_c, city, tier, status, reg, ts, ts])
                
                # Vehicle (5% kotor)
                if random.random() < DIRTY_RATE:
                    plate = ""
                    year_raw = random.choice(["1890", "tahun_kuda"])
                else:
                    plate = f"{info['plate_prefix']} {random.randint(1000, 9999)} {random.choice(['ABC', 'XYZ', 'GJK', 'RDE'])}"
                    year_raw = str(random.randint(2018, 2026))
                
                v_batch.append([f"VEH-{i:07d}", f"DRV-{i:07d}", plate, random.choice(BRANDS), random.choice(COLORS), year_raw, True, reg, ts])
            
            copy_batch(cur, "drivers", d_cols, d_batch)
            copy_batch(cur, "driver_vehicles", v_cols, v_batch)
            conn.commit()
            print(f"  -> drivers & vehicles: {start + BATCH_SIZE - 1:,} / {TOTAL_MAIN_ROWS:,}")

def seed_wallets(conn):
    print("\n[6/10] Mengisi 2.000.000 baris ke tabel gopay_wallets (1jt Rider + 1jt Driver)...")
    cols = ["wallet_id", "owner_id", "owner_type", "balance_raw", "wallet_status", "region", "updated_at"]
    base_ts = datetime(2026, 1, 5)
    with conn.cursor() as cur:
        for owner_type, prefix_w, prefix_o in [("RIDER", "WLT-R", "RDR"), ("DRIVER", "WLT-D", "DRV")]:
            for start in range(1, TOTAL_MAIN_ROWS + 1, BATCH_SIZE):
                batch = []
                for i in range(start, start + BATCH_SIZE):
                    reg = REGIONS_LIST[i % 3]
                    ts = (base_ts + timedelta(seconds=i)).isoformat()
                    if random.random() < DIRTY_RATE:
                        bal_raw = random.choice(["-75000", "saldo_error"])
                    else:
                        bal_raw = str(random.randint(15000, 1500000))
                    batch.append([f"{prefix_w}-{i:07d}", f"{prefix_o}-{i:07d}", owner_type, bal_raw, "ACTIVE", reg, ts])
                copy_batch(cur, "gopay_wallets", cols, batch)
                conn.commit()
            print(f"  -> gopay_wallets ({owner_type}): 1,000,000 selesai")

# ============================================================================
# 3. SEED MODUL CORE TRIP, LOGS, PAYMENTS & REVIEWS
# ============================================================================
def seed_trips_and_related(conn):
    print("\n[7/10 s/d 10/10] Mengisi goride_orders (1jt), order_status_logs (3jt), payments (1jt), trip_ratings_reviews (1jt)...")
    o_cols = ["order_id", "rider_id", "driver_id", "vehicle_id", "pickup_zone_id", "dropoff_zone_id", "distance_km_raw", "estimated_fare_raw", "surge_multiplier_raw", "order_status", "order_time_raw", "region", "updated_at"]
    l_cols = ["log_id", "order_id", "status_step", "event_time_raw", "actor_role", "region", "updated_at"]
    p_cols = ["payment_id", "order_id", "wallet_id", "promo_code", "payment_method", "gross_amount_raw", "discount_amount_raw", "platform_fee_raw", "payment_status", "paid_at_raw", "region", "updated_at"]
    r_cols = ["review_id", "order_id", "rider_id", "driver_id", "rating_score_raw", "feedback_tag", "review_comment", "region", "updated_at"]

    with conn.cursor() as cur:
        for start in range(1, TOTAL_MAIN_ROWS + 1, BATCH_SIZE):
            o_batch, l_batch, p_batch, r_batch = [], [], [], []
            for i in range(start, start + BATCH_SIZE):
                meta = get_order_deterministic(i)
                reg = meta["region"]
                r_idx = meta["region_idx"]
                order_id = f"ORD-{i:08d}"
                
                # Zone ID sesuai region (1-10 jkt, 11-20 jatim, 21-30 sulawesi)
                z_start = r_idx * 10 + 1
                z_pick = f"ZONE-{z_start + (i % 10):03d}"
                z_drop = f"ZONE-{z_start + ((i + 3) % 10):03d}"
                
                order_dt = meta["order_dt"]
                ts_upd = (order_dt + timedelta(minutes=meta["duration_mins"] + 5)).isoformat()
                status_str = "CANCELLED_BY_RIDER" if meta["is_cancelled"] else "COMPLETED"

                # --- A. goride_orders (5% kotor) ---
                if random.random() < DIRTY_RATE:
                    dist_raw = random.choice(["-4.5", "jauh_sekali"])
                    fare_raw = random.choice(["-18000", "gratis_bos"])
                    time_raw = "32-13-2026 99:99:99"
                else:
                    dist_raw = str(meta["dist"])
                    fare_raw = str(meta["est_fare"])
                    time_raw = order_dt.strftime("%Y-%m-%d %H:%M:%S")
                
                o_batch.append([order_id, meta["rider_id"], meta["driver_id"], meta["vehicle_id"], z_pick, z_drop, dist_raw, fare_raw, str(meta["surge"]), status_str, time_raw, reg, ts_upd])

                # --- B. order_status_logs (3 baris per order = 3.000.000 baris, 5% kotor) ---
                t_search = order_dt
                t_pickup = order_dt + timedelta(minutes=4)
                t_end = t_pickup + timedelta(minutes=meta["duration_mins"])
                end_step = "CANCELLED" if meta["is_cancelled"] else "COMPLETED"
                end_actor = "RIDER" if meta["is_cancelled"] else "DRIVER"

                if random.random() < DIRTY_RATE:
                    l_batch.append([f"LOG-{i:08d}-1", order_id, "NYASAR_STEP", "99-99-2026 00:00:00", "SYSTEM", reg, ts_upd])
                    l_batch.append([f"LOG-{i:08d}-2", order_id, "PICKED_UP", t_pickup.strftime("%Y-%m-%d %H:%M:%S"), "DRIVER", reg, ts_upd])
                    l_batch.append([f"LOG-{i:08d}-3", order_id, end_step, t_end.strftime("%Y-%m-%d %H:%M:%S"), end_actor, reg, ts_upd])
                else:
                    l_batch.append([f"LOG-{i:08d}-1", order_id, "SEARCHING", t_search.strftime("%Y-%m-%d %H:%M:%S"), "SYSTEM", reg, ts_upd])
                    l_batch.append([f"LOG-{i:08d}-2", order_id, "PICKED_UP", t_pickup.strftime("%Y-%m-%d %H:%M:%S"), "DRIVER", reg, ts_upd])
                    l_batch.append([f"LOG-{i:08d}-3", order_id, end_step, t_end.strftime("%Y-%m-%d %H:%M:%S"), end_actor, reg, ts_upd])

                # --- C. payments (5% kotor) ---
                wallet_id = f"WLT-R-{int(meta['rider_id'].split('-')[1]):07d}"
                disc = 3000 if meta["promo"] != "NONE" else 0
                plat_fee = 2000
                pay_status = "REFUNDED" if meta["is_cancelled"] else "PAID"
                
                if random.random() < DIRTY_RATE:
                    gross_raw = random.choice(["-25000", "nominal_rusak"])
                    pay_method = ""
                else:
                    gross_raw = str(meta["est_fare"])
                    pay_method = meta["pay_method"]
                
                p_batch.append([f"PAY-{i:08d}", order_id, wallet_id, meta["promo"], pay_method, gross_raw, str(disc), str(plat_fee), pay_status, t_end.strftime("%Y-%m-%d %H:%M:%S"), reg, ts_upd])

                # --- D. trip_ratings_reviews (5% kotor) ---
                if random.random() < DIRTY_RATE:
                    score_raw = random.choice(["-3", "99", "bintang_lima"])
                    tag = "Error Input"
                else:
                    score = random.choices([5, 4, 3, 2, 1], weights=[65, 22, 8, 3, 2])[0]
                    score_raw = str(score)
                    tag = random.choice(FEEDBACK_POS) if score >= 4 else random.choice(FEEDBACK_NEG)
                
                r_batch.append([f"REV-{i:08d}", order_id, meta["rider_id"], meta["driver_id"], score_raw, tag, f"Ulasan perjalanan {order_id}", reg, ts_upd])

            copy_batch(cur, "goride_orders", o_cols, o_batch)
            copy_batch(cur, "order_status_logs", l_cols, l_batch)
            copy_batch(cur, "payments", p_cols, p_batch)
            copy_batch(cur, "trip_ratings_reviews", r_cols, r_batch)
            conn.commit()
            print(f"  -> Batch orders/logs/payments/reviews s/d {start + BATCH_SIZE - 1:,} selesai")

if __name__ == "__main__":
    start_all = datetime.now()
    conn = psycopg2.connect(**DB_CONFIG)
    seed_reference_tables(conn)
    seed_riders(conn)
    seed_drivers_and_vehicles(conn)
    seed_wallets(conn)
    seed_trips_and_related(conn)
    conn.close()
    elapsed = (datetime.now() - start_all).total_seconds()
    print(f"\nSELESAI! Total 12.000.036 baris berhasil dimasukkan ke 10 tabel dalam {elapsed:.1f} detik.")