import os
import sys
import time
import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq


def pick_columns(cols: list[str]) -> dict:
    """
    BAN columns can vary slightly depending on the export.
    We try to map common names to a canonical set we need later.
    """
    # Candidates observed in BAN exports
    candidates = {
        "code_postal": ["code_postal", "postcode", "cp"],
        "nom_commune": ["nom_commune", "commune", "nomCommune"],
        "numero": ["numero", "numero_voie", "numeroVoie"],
        "suffixe": ["suffixe", "suffixe_numero", "suffixeNumero"],
        "nom_voie": ["nom_voie", "voie", "nomVoie", "libelle_voie", "libelleVoie"],
        "type_voie": ["type_voie", "typeVoie"],
        "latitude": ["latitude", "lat"],
        "longitude": ["longitude", "lon", "lng"],
        "score": ["score", "geo_score", "result_score"],
        "id": ["id", "id_ban", "cle_interop", "idAdresse", "id_adresse"],
    }

    lower = {c.lower(): c for c in cols}
    chosen = {}

    for canon, opts in candidates.items():
        for opt in opts:
            if opt.lower() in lower:
                chosen[canon] = lower[opt.lower()]
                break

    # Minimum required for partitioning + future join
    if "code_postal" not in chosen:
        raise ValueError("Impossible de trouver une colonne code_postal dans la BAN.")

    return chosen


def main():
    in_path = os.environ.get("BAN_GZ", "data_raw/adresses-france.csv.gz")
    out_dir = os.environ.get("BAN_OUT", "data_parquet/bronze/ban")
    chunksize = int(os.environ.get("BAN_CHUNKSIZE", "300000"))  # adjust if needed

    if not os.path.exists(in_path):
        print(f"[ERROR] Fichier introuvable: {in_path}", file=sys.stderr)
        sys.exit(1)

    os.makedirs(out_dir, exist_ok=True)

    # We don't know the separator for sure; BAN is often ';'
    # We'll sniff quickly by reading a few lines with python engine.
    sep = ";"
    sample = pd.read_csv(in_path, compression="gzip", nrows=50, sep=sep, dtype=str, engine="python")
    cols = list(sample.columns)

    colmap = pick_columns(cols)

    # Only load what we need in Bronze to keep it light
    usecols = list(dict.fromkeys(colmap.values()))  # unique, keep order

    print("[INFO] BAN input:", in_path)
    print("[INFO] BAN output:", out_dir)
    print("[INFO] Columns used:", usecols)
    print("[INFO] Chunksize:", chunksize)

    total_rows = 0
    t0 = time.time()

    # Read in chunks (streaming)
    reader = pd.read_csv(
        in_path,
        compression="gzip",
        sep=sep,
        dtype=str,
        usecols=usecols,
        chunksize=chunksize,
        engine="python",
    )

    for i, df in enumerate(reader, start=1):
        # Canonicalize column names (keep originals too if you want later; here we rename)
        renamed = {v: k for k, v in colmap.items()}
        df = df.rename(columns=renamed)

        # Basic cleaning for partitioning
        df["code_postal"] = df["code_postal"].astype(str).str.strip().str.zfill(5)
        # dept partition = first 2 chars (limits number of partitions)
        df["dept"] = df["code_postal"].str[:2]

        # Cast numeric coords if present
        for c in ["latitude", "longitude", "score"]:
            if c in df.columns:
                df[c] = pd.to_numeric(df[c], errors="coerce")

        # Write this chunk as a partitioned Parquet dataset
        table = pa.Table.from_pandas(df, preserve_index=False)
        pq.write_to_dataset(
            table,
            root_path=out_dir,
            partition_cols=["dept"],
            compression="zstd",
        )

        total_rows += len(df)
        if i % 5 == 0:
            elapsed = time.time() - t0
            print(f"[INFO] chunks={i} rows={total_rows:,} elapsed={elapsed:.1f}s")

    elapsed = time.time() - t0
    print(f"[DONE] BAN ingested rows={total_rows:,} in {elapsed:.1f}s")
    print(f"[DONE] Parquet dataset: {out_dir}")


if __name__ == "__main__":
    main()
