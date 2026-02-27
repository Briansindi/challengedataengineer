import os
import sys
import time
import zipfile
import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq


# Colonnes utiles (on garde le nécessaire pour /siret, /search, /stats et la jointure BAN)
WANTED = [
    "siret", "siren", "nic",
    "etatAdministratifEtablissement",          # open/closed (A/F)
    "activitePrincipaleEtablissement",         # NAF
    "denominationUniteLegale",                 # nom legal
    "nomUniteLegale", "prenom1UniteLegale",     # parfois utilisé (personnes)
    "enseigne1Etablissement", "denominationUsuelleEtablissement",
    "numeroVoieEtablissement", "indiceRepetitionEtablissement",
    "typeVoieEtablissement", "libelleVoieEtablissement",
    "codePostalEtablissement", "libelleCommuneEtablissement",
    "categorieEntreprise",                     # parfois présent selon millésime
]


def find_csv_inside_zip(zip_path: str) -> str:
    with zipfile.ZipFile(zip_path) as z:
        csvs = [n for n in z.namelist() if n.lower().endswith(".csv")]
        if not csvs:
            raise FileNotFoundError("Aucun .csv trouvé dans le zip SIRENE.")
        # souvent un seul gros csv
        return sorted(csvs, key=len)[0]


def main():
    zip_path = os.environ.get("SIRENE_ZIP", "data_raw/StockEtablissement_utf8.zip")
    out_dir = os.environ.get("SIRENE_OUT", "data_parquet/bronze/sirene_etablissement")
    chunksize = int(os.environ.get("SIRENE_CHUNKSIZE", "200000"))  # ajuste si besoin

    if not os.path.exists(zip_path):
        print(f"[ERROR] Fichier introuvable: {zip_path}", file=sys.stderr)
        sys.exit(1)

    os.makedirs(out_dir, exist_ok=True)

    csv_name = find_csv_inside_zip(zip_path)

    print("[INFO] SIRENE zip:", zip_path)
    print("[INFO] CSV inside zip:", csv_name)
    print("[INFO] Output:", out_dir)
    print("[INFO] Chunksize:", chunksize)

    t0 = time.time()
    total = 0

    with zipfile.ZipFile(zip_path) as z:
        with z.open(csv_name) as f:
            # SIRENE est généralement séparé par ';' en UTF-8
            # on lit une preview pour connaître les colonnes présentes
            # Détection sep : on lit l'entête brute puis on choisit , ou ;
            header = f.readline().decode("utf-8", errors="replace")
            sep = "," if header.count(",") > header.count(";") else ";"
            f.seek(0)

            preview = pd.read_csv(f, sep=sep, nrows=50, dtype=str, low_memory=False)
            cols = list(preview.columns)
            print("[INFO] Detected separator:", repr(sep))


    # usecols = intersection (ce qui existe réellement)
    usecols = [c for c in WANTED if c in cols]
    if "siret" not in usecols or "codePostalEtablissement" not in usecols:
        print("[ERROR] Colonnes critiques manquantes (siret / codePostalEtablissement).", file=sys.stderr)
        print("[INFO] Colonnes disponibles:", cols[:30], "...", file=sys.stderr)
        sys.exit(1)

    # Re-open stream from zip for chunking
    with zipfile.ZipFile(zip_path) as z:
        with z.open(csv_name) as f:
            reader = pd.read_csv(
                f,
                sep=sep,
                dtype=str,
                usecols=usecols,
                chunksize=chunksize,
                low_memory=False,
            )

            for i, df in enumerate(reader, start=1):
                # clean + partitions
                cp = df["codePostalEtablissement"].astype(str).str.strip().fillna("")
                cp = cp.str.replace(r"\s+", "", regex=True)

                # CP valide = exactement 5 chiffres
                valid = cp.str.match(r"^\d{5}$", na=False)

                # On garde toutes les lignes
                df["codePostalEtablissement"] = cp.where(valid, None)
                df["dept"] = cp.str[:2].where(valid, "99")


                # statut open/closed pour l'API (A=actif, F=fermé)
                if "etatAdministratifEtablissement" in df.columns:
                    df["status"] = df["etatAdministratifEtablissement"].map(
                        lambda x: "open" if str(x).strip().upper() == "A" else "closed"
                    )
                else:
                    df["status"] = None

                # SIRET nettoyé
                df["siret"] = df["siret"].astype(str).str.strip()

                # écriture parquet partitionnée
                table = pa.Table.from_pandas(df, preserve_index=False)
                pq.write_to_dataset(
                    table,
                    root_path=out_dir,
                    partition_cols=["dept"],
                    compression="zstd",
                )

                total += len(df)
                if i % 10 == 0:
                    elapsed = time.time() - t0
                    print(f"[INFO] chunks={i} rows={total:,} elapsed={elapsed:.1f}s")

    elapsed = time.time() - t0
    print(f"[DONE] SIRENE ingested rows={total:,} in {elapsed:.1f}s")
    print(f"[DONE] Parquet dataset: {out_dir}")


if __name__ == "__main__":
    main()
