import os
import re
import time
import duckdb

try:
    from unidecode import unidecode
except ImportError:
    unidecode = None


# Normalisation des libellés de voie (minimal mais efficace en 4 jours)
TYPE_MAP = {
    "AV": "AVENUE",
    "AVE": "AVENUE",
    "AVENUE": "AVENUE",
    "BD": "BOULEVARD",
    "BLVD": "BOULEVARD",
    "BOULEVARD": "BOULEVARD",
    "RUE": "RUE",
    "CHE": "CHEMIN",
    "CH": "CHEMIN",
    "CHEMIN": "CHEMIN",
    "IMP": "IMPASSE",
    "IMPASSE": "IMPASSE",
    "PL": "PLACE",
    "PLACE": "PLACE",
    "SQ": "SQUARE",
    "ALL": "ALLEE",
    "ALLEE": "ALLEE",
    "QUAI": "QUAI",
    "ROUTE": "ROUTE",
}


def norm_text(s: str) -> str:
    if s is None:
        return ""
    s = str(s)
    s = s.strip().upper()
    if unidecode:
        s = unidecode(s)  # remove accents
    s = re.sub(r"[^A-Z0-9' ]+", " ", s)
    s = re.sub(r"\s+", " ", s).strip()
    return s


def norm_street(type_voie: str, nom_voie: str) -> str:
    tv = norm_text(type_voie)
    nv = norm_text(nom_voie)

    if tv in TYPE_MAP:
        tv = TYPE_MAP[tv]
    elif tv == "":
        tv = ""

    street = (tv + " " + nv).strip()
    street = re.sub(r"\s+", " ", street).strip()
    return street


def main():
    in_glob = os.environ.get("BAN_BRONZE_GLOB", "data_parquet/bronze/ban/**/*.parquet")
    out_dir = os.environ.get("BAN_SILVER_OUT", "data_parquet/silver/ban_clean")

    os.makedirs(out_dir, exist_ok=True)

    con = duckdb.connect()

    t0 = time.time()

    # Détecter les colonnes réellement présentes dans le dataset Bronze
    cols = set(con.execute(f"SELECT * FROM parquet_scan('{in_glob}') LIMIT 0").df().columns)

    type_expr = "type_voie" if "type_voie" in cols else "''"
    lat_expr = "latitude" if "latitude" in cols else ("lat" if "lat" in cols else "NULL")
    lon_expr = "longitude" if "longitude" in cols else ("lon" if "lon" in cols else "NULL")
    score_expr = "score" if "score" in cols else "NULL"


    query = f"""
    SELECT
      code_postal,
      dept,
      id,
      nom_commune,
      numero,
      {type_expr} AS type_voie_raw,
      nom_voie,
      {lat_expr}::DOUBLE AS latitude,
      {lon_expr}::DOUBLE AS longitude,
      {score_expr}::DOUBLE AS score
    FROM parquet_scan('{in_glob}')
   """

    df = con.execute(query).df()

    # Normalisation Python (simple, rapide, fiable)
    df["code_postal"] = df["code_postal"].astype(str).str.zfill(5).str.strip()
    df["dept"] = df["code_postal"].str[:2]

    df["city_norm"] = df["nom_commune"].map(norm_text)

    # Numero: garde uniquement chiffres (ex: "20", "98")
    df["number_norm"] = df["numero"].astype(str).map(lambda x: re.sub(r"[^0-9]", "", x)).replace({"": None})

    # Voie normalisée
    df["street_norm"] = [
        norm_street(tv, nv) for tv, nv in zip(df.get("type_voie_raw", ""), df["nom_voie"])
    ]

    # Key de jointure (SIRENE utilisera la même logique)
    def build_key(row):
        if row["number_norm"] is None or row["street_norm"] == "" or row["city_norm"] == "":
            return None
        return f'{row["code_postal"]}|{row["number_norm"]}|{row["street_norm"]}|{row["city_norm"]}'

    df["addr_key"] = df.apply(build_key, axis=1)

    # Nettoyage colonnes finales
    keep = ["id", "code_postal", "dept", "city_norm", "number_norm", "street_norm", "addr_key", "latitude", "longitude", "score"]
    df = df[keep]

    # Écriture Silver partitionnée par dept (peu de fichiers, rapide)
    con.register("ban_clean_df", df)
    con.execute(f"""
      COPY (SELECT * FROM ban_clean_df)
      TO '{out_dir}'
      (FORMAT PARQUET, PARTITION_BY (dept), COMPRESSION ZSTD);
    """)

    elapsed = time.time() - t0
    print(f"[DONE] BAN Silver written to {out_dir} in {elapsed:.1f}s")
    print("[INFO] Example rows with addr_key:")
    print(df.dropna(subset=["addr_key"]).head(3).to_string(index=False))


if __name__ == "__main__":
    main()
