"""REST lookup service:  uvicorn mdm.api.app:app --port 8000

GET /health
GET /v1/{domain}/golden/{golden_id}      resolves retired IDs (merge lineage) to the current ID
GET /v1/{domain}/search?q=...            by golden ID, PAN, mobile, name ...
GET /v1/relationships/{golden_id}
Set MDM_API_KEY to require an `x-api-key` header (replace with the bank's gateway/SSO in production).
"""
from __future__ import annotations

import os

from fastapi import Depends, FastAPI, Header, HTTPException

from mdm.api import service
from mdm.core.store import Store

app = FastAPI(title="MDM Hub lookup API", version="1.0")
_store: Store | None = None


def store() -> Store:
    global _store
    if _store is None:
        _store = Store()
    return _store


def auth(x_api_key: str | None = Header(default=None)):
    key = os.environ.get("MDM_API_KEY")
    if key and x_api_key != key:
        raise HTTPException(401, "invalid api key")


@app.get("/health")
def health():
    return {"status": "ok"}


@app.get("/v1/{domain}/golden/{golden_id}", dependencies=[Depends(auth)])
def get_golden(domain: str, golden_id: str, s: Store = Depends(store)):
    try:
        out = service.lookup_golden(s, domain, golden_id)
    except FileNotFoundError:
        raise HTTPException(404, f"no golden table for domain '{domain}'")
    if not out["found"] and out["status"] == "UNKNOWN":
        raise HTTPException(404, "golden ID not found")
    return out


@app.get("/v1/{domain}/search", dependencies=[Depends(auth)])
def search(domain: str, q: str, limit: int = 20, s: Store = Depends(store)):
    try:
        return service.search(s, domain, q, min(limit, 200)).to_dict("records")
    except FileNotFoundError:
        raise HTTPException(404, f"no golden table for domain '{domain}'")


@app.get("/v1/relationships/{golden_id}", dependencies=[Depends(auth)])
def relationships(golden_id: str, s: Store = Depends(store)):
    return service.relationships_of(s, golden_id).to_dict("records")
