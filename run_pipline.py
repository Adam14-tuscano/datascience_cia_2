#!/usr/bin/env python3
"""
run_pipeline.py
Generates a synthetic "information.csv" dataset and demonstrates:
 - deduplication
 - retention trimming
 - daily aggregation (count, mean, min, max)
 - gzip compression
Outputs go to the ./outputs directory.
"""

import os
import gzip
import hashlib
import random
import argparse
from datetime import datetime, timedelta
import pandas as pd

def ensure_dir(p): os.makedirs(p, exist_ok=True)

def generate_data(n_rows, days_back, device_count=200):
    start_date = datetime.now() - timedelta(days=days_back)
    metrics = ['temp_c', 'humidity_pct', 'battery_v', 'cpu_pct']
    random.seed(42)
    rows = []
    for i in range(n_rows):
        ts = start_date + timedelta(seconds=random.randint(0, days_back*24*3600))
        device_id = f"device_{random.randint(1, device_count)}"
        metric = random.choice(metrics)
        # small chance to add an exact duplicate of the previous row
        if random.random() < 0.02 and rows:
            rows.append(rows[-1])
            continue
        if metric == 'temp_c':
            value = round(random.uniform(15, 40), 2)
        elif metric == 'humidity_pct':
            value = round(random.uniform(20, 95), 2)
        elif metric == 'battery_v':
            value = round(random.uniform(3.0, 4.2), 3)
        else:
            value = round(random.uniform(0, 100), 2)
        message = f"reading from {device_id}"
        rows.append({
            'timestamp': ts.isoformat(),
            'device_id': device_id,
            'metric': metric,
            'value': value,
            'message': message
        })
    return pd.DataFrame(rows)

def row_hash(row):
    s = f"{row['timestamp']}|{row['device_id']}|{row['metric']}|{row['value']}|{row['message']}"
    return hashlib.sha256(s.encode('utf-8')).hexdigest()

def dedupe_df(df):
    df = df.copy()
    df['row_hash'] = df.apply(row_hash, axis=1)
    df2 = df.drop_duplicates(subset='row_hash').drop(columns=['row_hash']).reset_index(drop=True)
    return df2

def trim_df(df, days):
    df2 = df.copy()
    df2['timestamp_dt'] = pd.to_datetime(df2['timestamp'])
    cutoff = datetime.now() - timedelta(days=days)
    result = df2[df2['timestamp_dt'] >= cutoff].drop(columns=['timestamp_dt']).reset_index(drop=True)
    return result

def aggregate_daily(df):
    df2 = df.copy()
    df2['timestamp_dt'] = pd.to_datetime(df2['timestamp'])
    df2['date'] = df2['timestamp_dt'].dt.date
    agg = df2.groupby(['date', 'metric']).value.agg(['count','mean','min','max']).reset_index()
    return agg

def gzip_file(in_path, out_path):
    with open(in_path, 'rb') as f_in, gzip.open(out_path, 'wb') as f_out:
        f_out.writelines(f_in)

def human(n):  # human readable bytes
    for unit in ['B','KB','MB','GB']:
        if n < 1024:
            return f"{n:.1f}{unit}"
        n /= 1024
    return f"{n:.1f}TB"

def main(args):
    out_dir = "outputs"
    ensure_dir(out_dir)

    print(f"[+] Generating {args.n_rows} rows (span {args.days_back} days)...")
    df = generate_data(args.n_rows, args.days_back)

    csv_path = os.path.join(out_dir, "information.csv")
    df.to_csv(csv_path, index=False)
    print(f"[+] Wrote raw CSV -> {csv_path} ({human(os.path.getsize(csv_path))})")

    print("[+] Deduplicating...")
    df_dedup = dedupe_df(df)
    dedup_path = os.path.join(out_dir, "deduped_information.csv")
    df_dedup.to_csv(dedup_path, index=False)
    print(f"    deduped rows: {len(df)} -> {len(df_dedup)}")

    print("[+] Trimming to last --retention-days (hot window)...")
    df_trimmed = trim_df(df, args.retention_days)
    trimmed_path = os.path.join(out_dir, "trimmed_information.csv")
    df_trimmed.to_csv(trimmed_path, index=False)
    print(f"    trimmed rows: {len(df_trimmed)}")

    print("[+] Aggregating daily summaries...")
    agg = aggregate_daily(df)
    summary_path = os.path.join(out_dir, "summary.csv")
    agg.to_csv(summary_path, index=False)
    print(f"    summaries written -> {summary_path}")

    print("[+] Compressing CSVs (gzip)...")
    gzip_file(csv_path, csv_path + '.gz')
    gzip_file(dedup_path, dedup_path + '.gz')

    report_files = [
        ('raw', csv_path),
        ('deduped', dedup_path),
        ('trimmed', trimmed_path),
        ('summary', summary_path),
        ('raw_gz', csv_path + '.gz'),
        ('deduped_gz', dedup_path + '.gz'),
    ]
    print("\n[+] Report (file sizes):")
    for name, path in report_files:
        if os.path.exists(path):
            print(f" - {name:12} {path}  {human(os.path.getsize(path))}")
        else:
            print(f" - {name:12} {path}  (missing)")

if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Space-efficient data pipeline demo")
    parser.add_argument("--n-rows", type=int, default=20000, help="Number of synthetic rows to generate")
    parser.add_argument("--days-back", type=int, default=90, help="Span of days to simulate")
    parser.add_argument("--retention-days", type=int, default=30, help="Hot retention window in days")
    args = parser.parse_args()
    main(args)
