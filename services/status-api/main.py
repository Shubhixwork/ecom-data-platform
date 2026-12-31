import json
import logging
import os
import sys
from datetime import datetime, timezone

from fastapi import FastAPI, HTTPException
from google.cloud import bigquery


class JsonFormatter(logging.Formatter):
    def format(self, record):
        return json.dumps({
            "severity": record.levelname,
            "service": "status-api",
            "message": record.getMessage(),
            "timestamp": datetime.now(timezone.utc).isoformat(),
        })


handler = logging.StreamHandler(sys.stdout)
handler.setFormatter(JsonFormatter())
logger = logging.getLogger("status-api")
logger.setLevel(logging.INFO)
logger.handlers = [handler]

PROJECT_ID = os.environ["PROJECT_ID"]
bq = bigquery.Client(project=PROJECT_ID)

app = FastAPI(title="Data Product Status API", version="1.0.0")


@app.get("/health")
def health():
    return {"status": "ok"}


@app.get("/v1/datasets/{name}/partitions/{date}")
def get_partition_status(name: str, date: str):
    sql = f"""
        SELECT dataset_name, CAST(partition_date AS STRING) AS partition_date,
               status, last_refresh_ts, row_count, dq_status, run_id
        FROM `{PROJECT_ID}.ops.dataset_status`
        WHERE dataset_name = @name AND partition_date = DATE(@dt)
        ORDER BY last_refresh_ts DESC
        LIMIT 1
    """
    cfg = bigquery.QueryJobConfig(
        query_parameters=[
            bigquery.ScalarQueryParameter("name", "STRING", name),
            bigquery.ScalarQueryParameter("dt", "STRING", date),
        ]
    )
    rows = list(bq.query(sql, job_config=cfg).result())
    if not rows:
        raise HTTPException(status_code=404, detail=f"No status found for {name} on {date}")
    r = rows[0]
    return {
        "dataset": r["dataset_name"],
        "partition_date": r["partition_date"],
        "status": r["status"],
        "last_refresh_time": r["last_refresh_ts"].isoformat(),
        "row_count": r["row_count"],
        "data_quality_result": r["dq_status"],
        "pipeline_run_id": r["run_id"],
    }


@app.get("/v1/datasets/{name}/freshness")
def get_dataset_freshness(name: str):
    sql = f"""
        SELECT dataset_name, CAST(partition_date AS STRING) AS latest_partition,
               status, last_refresh_ts, row_count, run_id
        FROM `{PROJECT_ID}.ops.dataset_status`
        WHERE dataset_name = @name
        ORDER BY partition_date DESC, last_refresh_ts DESC
        LIMIT 1
    """
    cfg = bigquery.QueryJobConfig(query_parameters=[bigquery.ScalarQueryParameter("name", "STRING", name)])
    rows = list(bq.query(sql, job_config=cfg).result())
    if not rows:
        raise HTTPException(status_code=404, detail=f"No status found for {name}")
    r = rows[0]
    lag_minutes = round((datetime.now(timezone.utc) - r["last_refresh_ts"]).total_seconds() / 60.0, 2)
    return {
        "dataset": r["dataset_name"],
        "latest_partition": r["latest_partition"],
        "status": r["status"],
        "last_refresh_time": r["last_refresh_ts"].isoformat(),
        "freshness_lag_minutes": lag_minutes,
        "row_count": r["row_count"],
        "pipeline_run_id": r["run_id"],
    }
