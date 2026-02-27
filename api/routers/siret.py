from fastapi import APIRouter, HTTPException
import duckdb
import os

router = APIRouter()

GOLD_GLOB = os.environ.get("GOLD_GLOB", "data_parquet/gold/golden_record/*.parquet")

@router.get("/siret/{siret}")
def get_by_siret(siret: str):
    siret = (siret or "").strip()
    if len(siret) != 14 or not siret.isdigit():
        raise HTTPException(status_code=400, detail="Invalid SIRET (must be 14 digits)")

    con = duckdb.connect()
    con.execute("PRAGMA threads=4;")

    # 1) Découvrir les colonnes dispo (évite les BinderException)
    try:
        cols = [c[0] for c in con.execute(
            f"DESCRIBE SELECT * FROM parquet_scan('{GOLD_GLOB}') LIMIT 1"
        ).fetchall()]
    except Exception as e:
        con.close()
        raise HTTPException(status_code=500, detail=f"Golden dataset not readable: {e}")

    wanted = ["siret", "rna", "name_norm", "naf", "status", "dateDebut", "dateFin"]
    select_cols = [c for c in wanted if c in cols]

    if "siret" not in cols:
        con.close()
        raise HTTPException(status_code=500, detail="Golden dataset missing required column: siret")

    # 2) Requête safe
    try:
        row = con.execute(
            f"""
            SELECT {", ".join(select_cols)}
            FROM parquet_scan('{GOLD_GLOB}')
            WHERE siret = ?
            LIMIT 1
            """,
            [siret],
        ).fetchone()
    except Exception as e:
        con.close()
        raise HTTPException(status_code=500, detail=f"Query failed: {e}")

    con.close()

    if not row:
        raise HTTPException(status_code=404, detail="SIRET not found")

    return dict(zip(select_cols, row))
