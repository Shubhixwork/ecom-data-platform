import base64
import json
import logging
import os
import sys
import uuid
from datetime import datetime, timezone
from typing import Optional

from fastapi import FastAPI, Header, HTTPException
from google.cloud import bigquery


class JsonFormatter(logging.Formatter):
    def format(self, record):
        return json.dumps({
            "severity": record.levelname,
            "service": "pii-lookup",
            "message": record.getMessage(),
            "timestamp": datetime.now(timezone.utc).isoformat(),
        })


handler = logging.StreamHandler(sys.stdout)
handler.setFormatter(JsonFormatter())
logger = logging.getLogger("pii-lookup")
logger.setLevel(logging.INFO)
logger.handlers = [handler]

PROJECT_ID = os.environ["PROJECT_ID"]
bq = bigquery.Client(project=PROJECT_ID)

app = FastAPI(title="Audited PII Lookup Service", version="1.0.0")


def extract_caller_identity(authorization: Optional[str], iap_email: Optional[str]) -> str:
    if iap_email:
        return iap_email.replace("accounts.google.com:", "")
    if authorization and authorization.startswith("Bearer "):
        token = authorization.split(" ", 1)[1].strip()
        parts = token.split(".")
        if len(parts) == 3:
            padded = parts[1] + "=" * (-len(parts[1]) % 4)
            claims = json.loads(base64.urlsafe_b64decode(padded.encode()).decode())
            return claims.get("email") or claims.get("sub") or "unknown-jwt-caller"
    return "unknown-iam-caller"


@app.get("/health")
def health():
    return {"status": "ok"}


@app.get("/v1/customers/{customer_id}")
def lookup_customer_pii(
    customer_id: str,
    authorization: Optional[str] = Header(default=None),
    x_goog_authenticated_user_email: Optional[str] = Header(default=None),
):
    caller = extract_caller_identity(authorization, x_goog_authenticated_user_email)

    sql = f"""
        SELECT customer_id, customer_token, name, email, phone, address, updated_ts
        FROM `{PROJECT_ID}.pii_vault.customer_pii`
        WHERE customer_id = @cid
        LIMIT 1
    """
    rows = list(
        bq.query(
            sql,
            job_config=bigquery.QueryJobConfig(query_parameters=[bigquery.ScalarQueryParameter("cid", "STRING", customer_id)]),
        ).result()
    )

    found = len(rows) > 0
    audit_id = f"aud-{uuid.uuid4().hex[:12]}"
    bq.query(
        f"""
        INSERT INTO `{PROJECT_ID}.ops.pii_audit_log` (audit_id, caller_identity, customer_id, accessed_at, found)
        VALUES (@aid, @caller, @cid, CURRENT_TIMESTAMP(), @found)
        """,
        job_config=bigquery.QueryJobConfig(
            query_parameters=[
                bigquery.ScalarQueryParameter("aid", "STRING", audit_id),
                bigquery.ScalarQueryParameter("caller", "STRING", caller),
                bigquery.ScalarQueryParameter("cid", "STRING", customer_id),
                bigquery.ScalarQueryParameter("found", "BOOL", found),
            ]
        ),
    ).result()

    logger.info(f"PII lookup audit_id={audit_id} caller={caller} customer_id={customer_id} found={found}")

    if not found:
        raise HTTPException(status_code=404, detail=f"Customer {customer_id} not found")

    r = rows[0]
    return {
        "audit_id": audit_id,
        "caller": caller,
        "customer_id": r["customer_id"],
        "name": r["name"],
        "email": r["email"],
        "phone": r["phone"],
        "address": r["address"],
    }
