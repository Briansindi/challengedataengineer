import os, time, duckdb

def main():
    sirene_glob = os.environ.get("SIRENE_GLOB", "data_raw/StockEtablissementHistorique_utf8.parquet")
    out_dir = "data_parquet/silver/sirene_key"
    os.makedirs(out_dir, exist_ok=True)

    con = duckdb.connect()
    con.execute("PRAGMA threads=4;")
    t0 = time.time()

    sql = f"""
    COPY (
      SELECT
        CAST(siret AS VARCHAR) AS siret,

        CASE
          WHEN UPPER(TRIM(COALESCE(etatAdministratifEtablissement, ''))) = 'A' THEN 'open'
          WHEN UPPER(TRIM(COALESCE(etatAdministratifEtablissement, ''))) = 'F' THEN 'closed'
          ELSE NULL
        END AS status,

        REGEXP_REPLACE(
          REGEXP_REPLACE(
            UPPER(TRIM(
              COALESCE(denominationUsuelleEtablissement, '')
              || ' ' ||
              COALESCE(enseigne1Etablissement, '')
              || ' ' ||
              COALESCE(enseigne2Etablissement, '')
              || ' ' ||
              COALESCE(enseigne3Etablissement, '')
            )),
            '[^A-Z0-9'' ]', ' '
          ),
          '\\s+', ' '
        ) AS name_norm,

        activitePrincipaleEtablissement AS naf,
        dateDebut,
        dateFin
      FROM parquet_scan('{sirene_glob}')
    )
    TO '{out_dir}/sirene_key.parquet'
    (FORMAT PARQUET, COMPRESSION ZSTD);
    """

    con.execute(sql)
    print(f"[DONE] sirene_key -> {out_dir}/sirene_key.parquet ({time.time()-t0:.1f}s)")

if __name__ == "__main__":
    main()
