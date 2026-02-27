import os
import time
import duckdb

def main():
    sirene_glob = os.environ.get("SIRENE_KEY_GLOB", "data_parquet/silver/sirene_key/*.parquet")
    rna_glob = os.environ.get("RNA_BRONZE_GLOB", "data_parquet/bronze/rna/**/*.parquet")
    out_dir = os.environ.get("LINK_OUT", "data_parquet/silver/link_siret_rna")
    out_file = f"{out_dir}/link.parquet"

    os.makedirs(out_dir, exist_ok=True)
    con = duckdb.connect()
    con.execute("PRAGMA threads=4;")
    t0 = time.time()

    # Match exact SIRET
    sql = f"""
    COPY (
      SELECT
        CAST(s.siret AS VARCHAR) AS siret,
        CAST(r.rna AS VARCHAR) AS rna,
        100 AS score,
        'exact_siret' AS method
      FROM parquet_scan('{sirene_glob}') s
      JOIN parquet_scan('{rna_glob}') r
        ON CAST(s.siret AS VARCHAR) = CAST(r.siret AS VARCHAR)
      WHERE r.siret IS NOT NULL AND CAST(r.siret AS VARCHAR) <> ''
    )
    TO '{out_file}'
    (FORMAT PARQUET, COMPRESSION ZSTD);
    """

    con.execute(sql)

    n = con.execute(f"SELECT COUNT(*) FROM parquet_scan('{out_file}')").fetchone()[0]
    print(f"[DONE] link_siret_rna -> {out_file} (rows={n:,}, {time.time()-t0:.1f}s)")

    # quick check
    cr = con.execute(f"""
      SELECT * FROM parquet_scan('{out_file}')
      WHERE siret='77567227200020'
      LIMIT 5
    """).fetchall()
    print("[CHECK] Croix Rouge links:", cr)

if __name__ == "__main__":
    main()
