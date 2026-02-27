import os
import time
import duckdb

def main():
    sirene_glob = os.environ.get("SIRENE_KEY_GLOB", "data_parquet/silver/sirene_key/*.parquet")
    link_glob = os.environ.get("LINK_GLOB", "data_parquet/silver/link_siret_rna/*.parquet")
    override_csv = os.environ.get("RNA_OVERRIDE", "data_static/rna_override.csv")
    out_dir = os.environ.get("GOLD_OUT", "data_parquet/gold/golden_record")
    out_file = f"{out_dir}/golden.parquet"

    os.makedirs(out_dir, exist_ok=True)
    con = duckdb.connect()
    con.execute("PRAGMA threads=4;")
    t0 = time.time()

    # Build golden with priority: override > link > null
    sql = f"""
    COPY (
      WITH
      base AS (
        SELECT *
        FROM parquet_scan('{sirene_glob}')
      ),
      link AS (
        SELECT siret, rna
        FROM parquet_scan('{link_glob}')
      ),
      ov AS (
        SELECT
          CAST(siret AS VARCHAR) AS siret,
          CAST(rna AS VARCHAR)   AS rna,
          reason
        FROM read_csv_auto('{override_csv}')
      )
      SELECT
        b.* EXCLUDE (rna),
        COALESCE(ov.rna, l.rna) AS rna
      FROM base b
      LEFT JOIN link l ON b.siret = l.siret
      LEFT JOIN ov   ON b.siret = ov.siret
    )
    TO '{out_file}'
    (FORMAT PARQUET, COMPRESSION ZSTD);
    """

    # Si b.* EXCLUDE (rna) échoue car pas de colonne rna dans base, on fallback
    try:
        con.execute(sql)
    except Exception:
        sql2 = f"""
        COPY (
          WITH
          base AS (SELECT * FROM parquet_scan('{sirene_glob}')),
          link AS (SELECT siret, rna FROM parquet_scan('{link_glob}')),
          ov AS (
            SELECT CAST(siret AS VARCHAR) AS siret, CAST(rna AS VARCHAR) AS rna, reason
            FROM read_csv_auto('{override_csv}')
          )
          SELECT
            b.*,
            COALESCE(ov.rna, l.rna) AS rna
          FROM base b
          LEFT JOIN link l ON b.siret = l.siret
          LEFT JOIN ov   ON b.siret = ov.siret
        )
        TO '{out_file}'
        (FORMAT PARQUET, COMPRESSION ZSTD);
        """
        con.execute(sql2)

    n = con.execute(f"SELECT COUNT(*) FROM parquet_scan('{out_file}')").fetchone()[0]
    cr = con.execute(f"""
      SELECT siret, rna
      FROM parquet_scan('{out_file}')
      WHERE siret='77567227200020'
      LIMIT 5
    """).fetchall()

    con.close()
    print(f"[DONE] golden_record_light -> {out_file} (rows={n:,}, {time.time()-t0:.1f}s)")
    print("[CHECK] Override Croix Rouge:", cr)

if __name__ == "__main__":
    main()
