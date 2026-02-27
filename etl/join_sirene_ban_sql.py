import os, time, duckdb

def main():
    sirene_glob = "data_parquet/silver/sirene_key/**/*.parquet"
    ban_glob = "data_parquet/silver/ban_clean/**/*.parquet"
    out_dir = "data_parquet/silver/sirene_clean"
    os.makedirs(out_dir, exist_ok=True)
    con = duckdb.connect()
    t0 = time.time()

    sql = f"""
    COPY (
      WITH s AS (
        SELECT
          *,
          CASE
            WHEN number_norm IS NULL OR street_norm IS NULL OR street_norm='' OR city_norm IS NULL OR city_norm=''
            THEN NULL
            ELSE code_postal || '|' || number_norm || '|' || street_norm || '|' || city_norm
          END AS addr_key
        FROM parquet_scan('{sirene_glob}')
      )
      SELECT
        s.*,
        b.latitude,
        b.longitude,
        CASE WHEN b.latitude IS NOT NULL AND b.longitude IS NOT NULL THEN TRUE ELSE FALSE END AS is_ban_validated
      FROM s
      LEFT JOIN parquet_scan('{ban_glob}') b
        ON s.code_postal = b.code_postal
       AND s.number_norm = b.number_norm
       AND s.street_norm = b.street_norm
       AND s.city_norm = b.city_norm
    )
    TO '{out_dir}'
    (FORMAT PARQUET, PARTITION_BY (dept), COMPRESSION ZSTD);
    """

    con.execute(sql)
    print(f"[DONE] sirene_clean -> {out_dir} ({time.time()-t0:.1f}s)")

if __name__ == "__main__":
    main()
