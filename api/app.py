from fastapi import FastAPI
from api.routers import ping, siret

app = FastAPI(title="ETL Challenge API", version="1.0")

app.include_router(ping.router, prefix="/api/v1")
app.include_router(siret.router, prefix="/api/v1")
