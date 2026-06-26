from fastapi import FastAPI, UploadFile, File, HTTPException
from datetime import datetime, UTC
from uuid import uuid4
from typing import Optional

from database import get_conn
from worker import process_job

app = FastAPI()

@app.get('/jobs')
def get_jobs(status: Optional[str] = None):
    conn = get_conn()

    try:
        with conn.cursor() as cur:
            if status:
                cur.execute(
                    """
                    SELECT id, filename, status, row_count_clean, created_at
                    FROM jobs
                    WHERE status = %s
                    ORDER BY created_at DESC
                    """, (status,)
                )
            else:
                cur.execute(
                    """
                    SELECT id, filename, status, row_count_clean, created_at
                    FROM jobs
                    ORDER BY created_at DESC
                    """
                )
            
            rows = cur.fetchall()

            jobs = [
                {
                    "id": row[0],
                    "filename": row[1],
                    "status": row[2],
                    "row_count": row[3],
                    "created_at": row[4]
                }
                for row in rows
            ]

            return jobs
    finally:
        conn.close()

@app.post('/jobs/upload')
async def jobs_upload(file: UploadFile = File(...)):
    # File validation
    filename = file.filename
    if filename is None:
        raise HTTPException(400, "Missing filename")
    if not filename.lower().endswith(".csv"):
        raise HTTPException(400, "Only .csv files are allowed")
    
    # Job record
    job_id = insert_job_record(filename)

    # File storage
    file_contents = await file.read()
    with open(f"uploads/{job_id}.csv", "wb") as f:
        f.write(file_contents)
    
    # Queue job
    process_job.delay(job_id) #type: ignore

    return {
    "job_id": job_id,
    "status": "PENDING"
    }

@app.get('/jobs/{job_id}/status')
async def job_status(job_id: str):
    conn = get_conn()

    try:
        with conn.cursor() as cur:
            cur.execute(
                """
                SELECT status
                FROM jobs
                WHERE id = %s
                """, (job_id,)
            )

            result = cur.fetchone()
            if result is None:
                raise HTTPException(404, "Job not found")

            status = result[0]

            if status == "COMPLETED":
                cur.execute(
                    """
                    SELECT 
                        id, total_spend_inr, total_spend_usd, 
                        top_merchants, anomaly_count
                    FROM job_summaries
                    WHERE job_id = %s
                    """, (job_id,)
                )

                summary = cur.fetchone()

                if summary is None:
                    raise HTTPException(404, "Summary not found")

                return {
                    "status": status,
                    "summary": {
                        "id": summary[0], # type: ignore
                        "total_spend_inr": summary[1], # type: ignore
                        "total_spend_usd": summary[2], # type: ignore
                        "top_merchants": summary[3], # type: ignore
                        "anomaly_count": summary[4] # type: ignore
                    }
                }
            else:
                return {
                    "status": status
                }
    finally:
        conn.close()

@app.get('/jobs/{job_id}/results')
def get_results(job_id: str):
    conn = get_conn()

    try:
        with conn.cursor() as cur:
            cur.execute(
                """
                SELECT
                    txn_id, date, merchant, amount, currency,
                    status, category, account_id, is_anomaly, 
                    anomaly_reason
                FROM transactions
                WHERE job_id = %s
                """, (job_id,)
            )

            transactions = cur.fetchall()

            cur.execute(
                """
                SELECT
                    total_spend_inr, total_spend_usd, top_merchants,
                    anomaly_count, narrative, risk_level
                FROM job_summaries
                WHERE job_id = %s
                """, (job_id,)
            )

            summary = cur.fetchone()
            category_breakdown = get_category_breakdown(transactions)

            return {
                "transactions": transactions,
                "category_breakdown": category_breakdown,
                "summary": {
                    "total_spend_inr": summary[0], # type: ignore
                    "total_spend_usd": summary[1], # type: ignore
                    "top_merchants": summary[2], # type: ignore
                    "anomaly_count": summary[3], # type: ignore
                    "narrative": summary[4], # type: ignore
                    "risk_level": summary[5] # type: ignore
                }
            }
    finally:
        conn.close()

# Insert job records into db (postgres)
def insert_job_record(filename: str):
    conn = get_conn()
    job_id = str(uuid4())
    created_at = datetime.now(UTC)

    try:
        with conn.cursor() as cur:
            cur.execute(
                """
                INSERT INTO jobs (id, filename, status, created_at)
                VALUES (%s, %s, %s, %s)
                """, (
                    job_id,
                    filename,
                    "PENDING",
                    created_at,
                )
            )
        conn.commit()
    finally:
        conn.close()
        
    return job_id

def get_category_breakdown(transactions):
    category_breakdown = {}

    for txn in transactions:
        category = txn[6]
        amount = txn[3]

        category_breakdown.setdefault(category, 0)

        category_breakdown[category] += amount
    return category_breakdown