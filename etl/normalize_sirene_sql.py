import os
import time
import duckdb

def main():
    sirene_glob = os.environ.get("SIRENE_BRONZE_GLOB", "data_parquet/bronze/sirene_etablissement/**/*.parquet")
    ban_glob = os.environ.get("BAN_SILVER_GLOB", "data_parquet/silver/ban_clean/**/*.parquet")
    out_dir = os.environ.get("SIRENE_SILVER_OUT", "data_parquet/silver/sirene_clean")

    os.makedirs(out_dir, exist_ok=True)
    con = duckdb.connect()
    t0 = time.time()

    sql = f"""
    COPY (
      WITH sir AS (
        SELECT
          siret,
          status,
          LPAD(TRIM(CAST(codePostalEtablissement AS VARCHAR)), 5, '0') AS code_postal,
          SUBSTR(LPAD(TRIM(CAST(codePostalEtablissement AS VARCHAR)), 5, '0'), 1, 2) AS dept,

          -- City
          REGEXP_REPLACE(
            REGEXP_REPLACE(UPPER(TRIM(CAST(libelleCommuneEtablissement AS VARCHAR))), '[^A-Z0-9'' ]', ' '),
            '\\s+', ' '
          ) AS city_norm,

          -- Number (digits only)
          NULLIF(REGEXP_REPLACE(TRIM(CAST(numeroVoieEtablissement AS VARCHAR)), '[^0-9]', ''), '') AS number_norm,

          -- Street (type + libelle)
          REGEXP_REPLACE(
            REGEXP_REPLACE(
              UPPER(TRIM(COALESCE(CAST(typeVoieEtablissement AS VARCHAR), '') || ' ' || COALESCE(CAST(libelleVoieEtablissement AS VARCHAR), ''))),
              '[^A-Z0-9'' ]', ' '
            ),
            '\\s+', ' '
          ) AS street_norm
        FROM parquet_scan('{sirene_glob}')
      ),
      sir_key AS (
        SELECT
          siret,
          status,
          code_postal,
          dept,
          city_norm,
          number_norm,
          street_norm,
          CASE
            WHEN number_norm IS NULL OR street_norm IS NULL OR street_norm = '' OR city_norm IS NULL OR city_norm = ''
            THEN NULL
            ELSE code_postal || '|' || number_norm || '|' || street_norm || '|' || city_norm
          END AS addr_key
        FROM sir
      ),
      joined AS (
        SELECT
          s.*,
          b.latitude,
          b.longitude,
          CASE WHEN b.latitude IS NOT NULL AND b.longitude IS NOT NULL THEN TRUE ELSE FALSE END AS is_ban_validated
        FROM sir_key s
        LEFT JOIN parquet_scan('{ban_glob}') b
          ON s.code_postal = b.code_postal
         AND s.number_norm = b.number_norm
         AND s.street_norm = b.street_norm
         AND s.city_norm = b.city_norm
      )
      SELECT * FROM joined
    )
    TO '{out_dir}'
    (FORMAT PARQUET, PARTITION_BY (dept), COMPRESSION ZSTD);
    """

    con.execute(sql)

    elapsed = time.time() - t0
    print(f"[DONE] SIRENE Silver written to {out_dir} in {elapsed:.1f}s")
    cnt = con.execute(f"SELECT COUNT(*) FROM parquet_scan('{out_dir}/**/*.parquet')").fetchone()[0]
    print(f"[INFO] Rows: {cnt:,}")

if __name__ == "__main__":
    main()
