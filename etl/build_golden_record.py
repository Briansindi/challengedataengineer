import os
import time
import duckdb

def main():
    sirene_glob = os.environ.get("SIRENE_CLEAN_GLOB", "data_parquet/silver/sirene_clean/**/*.parquet")
    link_glob = os.environ.get("LINK_SIRET_RNA_GLOB", "data_parquet/silver/link_siret_rna/*.parquet")
    out_dir = os.environ.get("GOLD_OUT", "data_parquet/gold/golden_record")

    os.makedirs(out_dir, exist_ok=True)
    con = duckdb.connect()
    con.execute("PRAGMA threads=4;")

    t0 = time.time()

    # NOTE: sirene_clean contient déjà lat/lon + is_ban_validated
    # link_siret_rna contient siret, rna (et score/method si tu les as gardés)
    sql = f"""
    COPY (
      WITH s AS (
        SELECT
          siret,
          status,
          code_postal,
          dept,
          city_norm,
          number_norm,
          street_norm,
          addr_key,
          latitude,
          longitude,
          is_ban_validated
        FROM parquet_scan('{sirene_glob}')
      ),
      l AS (
        SELECT
          siret,
          rna
        FROM parquet_scan('{link_glob}')
      )
      SELECT
        s.*,
        l.rna
      FROM s
      LEFT JOIN l USING (siret)
    )
    TO '{out_dir}'
    (FORMAT PARQUET, PARTITION_BY (dept), COMPRESSION ZSTD);
    """
    con.execute(sql)

    elapsed = time.time() - t0
    print(f"[DONE] golden_record -> {out_dir} ({elapsed:.1f}s)")

if __name__ == "__main__":
    main()
