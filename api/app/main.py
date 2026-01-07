import os
from typing import Any, Dict, List, Optional

from elasticsearch import Elasticsearch, NotFoundError
from fastapi import FastAPI, HTTPException, Query
from pydantic import BaseModel
from sqlalchemy import create_engine, text
from sqlalchemy.engine import Engine


DATABASE_URL = os.environ.get(
    "DATABASE_URL", "postgresql+psycopg://pipeline:pipeline@postgres:5432/pipeline"
)
ELASTICSEARCH_HOST = os.environ.get("ELASTICSEARCH_HOST", "http://elasticsearch:9200")

engine: Engine = create_engine(DATABASE_URL, pool_pre_ping=True)
es_client = Elasticsearch(ELASTICSEARCH_HOST)

app = FastAPI(title="Mini GBIF API", version="0.1.0")


class Occurrence(BaseModel):
    gbif_id: str
    dataset_key: str
    scientific_name: Optional[str] = None
    country_code: Optional[str] = None
    basis_of_record: Optional[str] = None
    event_year: Optional[int] = None
    event_date: Optional[str] = None
    decimal_latitude: Optional[float] = None
    decimal_longitude: Optional[float] = None
    lat_bucket: Optional[int] = None
    lon_bucket: Optional[int] = None
    run_id: Optional[str] = None


def query_postgres(query: str, params: Dict[str, Any]) -> List[Dict[str, Any]]:
    with engine.begin() as conn:
        rows = conn.execute(text(query), params).mappings().all()
    return [dict(row) for row in rows]


@app.get("/health")
def health_check():
    try:
        query_postgres("SELECT 1", {})
        es_ok = es_client.ping()
    except Exception as exc:  # pylint: disable=broad-except
        raise HTTPException(status_code=500, detail=str(exc)) from exc

    return {"postgres": "ok", "elasticsearch": "ok" if es_ok else "error"}


@app.get("/occurrence/{gbif_id}", response_model=Occurrence)
def get_occurrence(gbif_id: str):
    rows = query_postgres(
        """
        SELECT gbif_id, dataset_key::text, scientific_name, country_code,
               basis_of_record, event_year, event_date, decimal_latitude,
               decimal_longitude, lat_bucket, lon_bucket, run_id
        FROM ingest.occurrence_valid
        WHERE gbif_id = :gbif_id
        ORDER BY event_date DESC NULLS LAST
        LIMIT 1
        """,
        {"gbif_id": gbif_id},
    )
    if not rows:
        raise HTTPException(status_code=404, detail="Occurrence not found")
    row = rows[0]
    if row.get("event_date"):
        row["event_date"] = row["event_date"].isoformat()
    return row


@app.get("/occurrence/search")
def search_occurrence(
    q: Optional[str] = None,
    countryCode: Optional[str] = Query(None, max_length=2),
    basisOfRecord: Optional[str] = None,
    datasetKey: Optional[str] = None,
    year: Optional[int] = None,
    bbox: Optional[str] = Query(
        None,
        description="Bounding box formatted as minLon,minLat,maxLon,maxLat",
    ),
    size: int = Query(20, ge=1, le=500),
):
    if not es_client.indices.exists(index="occurrence"):
        raise HTTPException(status_code=503, detail="Elasticsearch index missing")

    must: List[Dict[str, Any]] = []
    filters: List[Dict[str, Any]] = []

    if q:
        must.append({"match": {"scientific_name": q}})
    if countryCode:
        filters.append({"term": {"country_code": countryCode.upper()}})
    if basisOfRecord:
        filters.append({"term": {"basis_of_record": basisOfRecord.upper()}})
    if datasetKey:
        filters.append({"term": {"dataset_key": datasetKey}})
    if year:
        filters.append({"term": {"event_year": year}})
    if bbox:
        values = bbox.split(",")
        if len(values) != 4:
            raise HTTPException(status_code=400, detail="bbox must have four comma separated values")
        min_lon, min_lat, max_lon, max_lat = map(float, values)
        filters.append(
            {
                "geo_bounding_box": {
                    "location": {
                        "top_left": {"lat": max_lat, "lon": min_lon},
                        "bottom_right": {"lat": min_lat, "lon": max_lon},
                    }
                }
            }
        )

    body = {"query": {"bool": {"must": must or [{"match_all": {}}], "filter": filters}}, "size": size}

    try:
        response = es_client.search(index="occurrence", body=body)
    except NotFoundError:
        raise HTTPException(status_code=404, detail="Index not found") from None

    hits = [
        {
            "id": hit["_id"],
            "score": hit["_score"],
            **hit["_source"],
        }
        for hit in response["hits"]["hits"]
    ]
    return {"total": response["hits"]["total"], "results": hits}


@app.get("/datasets/{dataset_key}/runs")
def list_runs(dataset_key: str, limit: int = Query(10, ge=1, le=50)):
    rows = query_postgres(
        """
        SELECT dataset_key::text, dataset_label, run_id, ingest_date,
               valid_count, invalid_count, created_at
        FROM ingest.ingest_run
        WHERE dataset_key = :dataset_key::uuid
        ORDER BY created_at DESC
        LIMIT :limit
        """,
        {"dataset_key": dataset_key, "limit": limit},
    )
    return {"runs": rows}
