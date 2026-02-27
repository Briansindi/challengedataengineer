import os
import sys
import time
import zipfile
import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq

# Colonnes utiles dans WALDEC
WANTED = [
    "id",              # -> rna
    "titre",
    "siret",
    "adrs_codepostal",
    "adrs_libcommune",
]

def main():
    zip_path = os.environ.get("RNA_ZIP", "data_raw/rna_waldec.zip")
    out_dir = os.environ.get("RNA_OUT", "data_parquet/bronze/rna")
    chunksize = int(os.environ.get("RNA_CHUNKSIZE", "200000"))

    if not os.path.exists(zip_path):
        print(f"[ERROR] Fichier introuvable: {zip_path}", file=sys.stderr)
        sys.exit(1)

    os.makedirs(out_dir, exist_ok=True)

    print("[INFO] RNA zip:", zip_path)
    print("[INFO] Output:", out_dir)
    print("[INFO] Chunksize:", chunksize)

    t0 = time.time()
    total = 0
    n_csv = 0

    with zipfile.ZipFile(zip_path) as z:
        csv_files = [n for n in z.namelist() if n.lower().endswith(".csv")]
        print("[INFO] CSV found:", len(csv_files))

        for csv_name in sorted(csv_files):
            n_csv += 1
            print(f"[INFO] Processing {n_csv}/{len(csv_files)}:", csv_name)

            with z.open(csv_name) as f:
                # WALDEC est en ';'
                reader = pd.read_csv(
                    f,
                    sep=";",
                    dtype=str,
                    usecols=lambda c: c in WANTED,
                    chunksize=chunksize,
                    low_memory=False,
                )

                for df in reader:
                    # rename id -> rna
                    df = df.rename(columns={"id": "rna"})

                    # clean
                    if "siret" in df.columns:
                        df["siret"] = df["siret"].astype(str).str.strip()
                        df.loc[df["siret"].isin(["", "nan", "None"]), "siret"] = None

                    if "adrs_codepostal" in df.columns:
                        cp = df["adrs_codepostal"].astype(str).str.strip()
                        cp = cp.str.replace(r"\s+", "", regex=True)
                        df["code_postal"] = cp.where(cp.str.match(r"^\d{5}$", na=False), None)
                    else:
                        df["code_postal"] = None

                    # dept partition (99 if missing)
                    df["dept"] = df["code_postal"].str[:2].fillna("99")

                    table = pa.Table.from_pandas(df, preserve_index=False)
                    pq.write_to_dataset(
                        table,
                        root_path=out_dir,
                        partition_cols=["dept"],
                        compression="zstd",
                    )
                    total += len(df)

    print(f"[DONE] RNA ingested rows={total:,} in {time.time()-t0:.1f}s")
    print(f"[DONE] Parquet dataset: {out_dir}")

if __name__ == "__main__":
    main()
