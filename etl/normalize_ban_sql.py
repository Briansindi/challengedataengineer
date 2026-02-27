import os
import time
import duckdb

def main():
    in_glob = os.environ.get("BAN_BRONZE_GLOB", "data_parquet/bronze/ban/**/*.parquet")
    out_dir = os.environ.get("BAN_SILVER_OUT", "data_parquet/silver/ban_clean")

    os.makedirs(out_dir, exist_ok=True)
    con = duckdb.connect()
    t0 = time.time()

    # Détection colonnes présentes (robuste à BAN export)
    cols = set(con.execute(f"SELECT * FROM parquet_scan('{in_glob}') LIMIT 0").df().columns)

    lat_expr = "latitude" if "latitude" in cols else ("lat" if "lat" in cols else "NULL")
    lon_expr = "longitude" if "longitude" in cols else ("lon" if "lon" in cols else "NULL")
    score_expr = "score" if "score" in cols else "NULL"

    # NOTE: on fait une normalisation SQL pragmatique:
    # - upper
    # - trim
    # - suppression accents partielle via TRANSLATE (bon compromis)
    # - nettoyage caractères non alphanum (regex)
    # - addr_key = cp|numero|street|city
    # (On pourra raffiner plus tard si nécessaire.)
    sql = f"""
    COPY (
      WITH src AS (
        SELECT
          LPAD(TRIM(CAST(code_postal AS VARCHAR)), 5, '0') AS code_postal,
          SUBSTR(LPAD(TRIM(CAST(code_postal AS VARCHAR)), 5, '0'), 1, 2) AS dept,
          id,
          TRIM(CAST(nom_commune AS VARCHAR)) AS nom_commune,
          TRIM(CAST(numero AS VARCHAR)) AS numero,
          TRIM(CAST(nom_voie AS VARCHAR)) AS nom_voie,
          CAST({lat_expr} AS DOUBLE) AS latitude,
          CAST({lon_expr} AS DOUBLE) AS longitude,
          CAST({score_expr} AS DOUBLE) AS score
        FROM parquet_scan('{in_glob}')
      ),
      norm AS (
        SELECT
          id,
          code_postal,
          dept,

          -- City normalization (uppercase + remove accents (partial) + collapse spaces)
          REGEXP_REPLACE(
            REGEXP_REPLACE(
              UPPER(TRANSLATE(nom_commune,
                'àáâäãåçèéêëìíîïñòóôöõùúûüýÿ',
                'AAAAAACEEEEIIIINOOOOOUUUUYY'
              )),
              '[^A-Z0-9'' ]', ' '
            ),
            '\\s+', ' '
          ) AS city_norm,

          -- number digits only
          NULLIF(REGEXP_REPLACE(numero, '[^0-9]', ''), '') AS number_norm,

          -- street normalization (no type_voie here; we keep it simple)
          REGEXP_REPLACE(
            REGEXP_REPLACE(
              UPPER(TRANSLATE(nom_voie,
                'àáâäãåçèéêëìíîïñòóôöõùúûüýÿ',
                'AAAAAACEEEEIIIINOOOOOUUUUYY'
              )),
              '[^A-Z0-9'' ]', ' '
            ),
            '\\s+', ' '
          ) AS street_norm,

          latitude,
          longitude,
          score
        FROM src
      )
      SELECT
        id,
        code_postal,
        dept,
        city_norm,
        number_norm,
        street_norm,
        CASE
          WHEN number_norm IS NULL OR street_norm IS NULL OR street_norm = '' OR city_norm IS NULL OR city_norm = ''
          THEN NULL
          ELSE code_postal || '|' || number_norm || '|' || street_norm || '|' || city_norm
        END AS addr_key,
        latitude,
        longitude,
        score
      FROM norm
    )
    TO '{out_dir}'
    (FORMAT PARQUET, PARTITION_BY (dept), COMPRESSION ZSTD);
    """

    con.execute(sql)

    elapsed = time.time() - t0
    print(f"[DONE] BAN Silver (SQL streaming) written to {out_dir} in {elapsed:.1f}s")

    # Mini check
    count = con.execute(f"SELECT COUNT(*) FROM parquet_scan('{out_dir}/**/*.parquet')").fetchone()[0]
    print(f"[INFO] Rows written: {count:,}")

if __name__ == "__main__":
    main()
