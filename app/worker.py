from celery import Celery
from datetime import datetime, UTC
from collections import defaultdict
from statistics import median
import csv
import re
from google import genai
import os
import json
import time
from uuid import uuid4
from collections import Counter

from database import get_conn

celery = Celery(
    "worker",
    broker=f"redis://{os.getenv("REDIS_HOST")}:6379/0",
    backend=f"redis://{os.getenv("REDIS_HOST")}:6379/0"
)

@celery.task
def process_job(job_id):
    print(f"Processing job ({job_id})")
    try:
        update_job(job_id, 'PROCESSING')
        rows = load_csv(job_id)

        row_count_raw = len(rows)
        clean_rows = clean_data(rows)
        row_count_clean = len(clean_rows)

        detect_anomalies(clean_rows)
        llm_category_classification(clean_rows)
        save_transactions(clean_rows, job_id)
        create_summary(clean_rows, job_id)
        
        complete_job(job_id, row_count_raw, row_count_clean)
    except Exception as e:
        fail_job(job_id, str(e))

def update_job(job_id: str, status: str):
    conn = get_conn()

    try:
        with conn.cursor() as cur:
            cur.execute(
                """
                UPDATE jobs
                SET status = %s
                WHERE id = %s
                """, (status, job_id,)
            )
        conn.commit()
    finally:
        conn.close()

def load_csv(job_id: str):
    # Read csv from storage
    with open(f"uploads/{job_id}.csv", newline="") as f:
            reader = csv.DictReader(f)
            return list(reader)

def clean_data(rows):
    seen = set()
    clean_rows = []

    # Removing duplicates
    for row in rows:
        key = tuple(row.items())

        if key not in seen:
            seen.add(key)
            clean_rows.append(row)

    # Data cleaning & normalisation
    for row in clean_rows:
        row["status"] = row["status"].upper()
        row["currency"] = row["currency"].upper()
        row["amount"] = re.sub(
            r"[₹$,]",
            "",
            row["amount"]
        )
        row["amount"] = float(row["amount"])

        # Initializing anomaly attributes
        row["is_anomaly"] = False
        row["anomaly_reasons"] = []

        if not row["category"]:
            row["category"] = "Uncategorised"
        
        try:
            row["date"] = normalise_date(row["date"])
        except ValueError:
            continue

    return clean_rows

def normalise_date(date: str):
    formats = [
        "%d-%m-%Y", # DD-MM-YYYY
        "%Y/%m/%d"  # YYYY/MM/DD
    ]

    for format in formats:
        try:
            return datetime.strptime(
                date.strip(),
                format
            ).date().isoformat()
        except ValueError:
            continue
    
    raise ValueError(f"Invalid date format: {date}")

def detect_anomalies(rows):
    flag_outliers(rows)
    flag_currency_mismatch(rows)

    # Joining multiple anomaly reasons
    for row in rows:
        row["anomaly_reason"] = ", ".join(
            row["anomaly_reasons"]
        )

def flag_outliers(rows):
    # Group amount by accounts
    accounts = defaultdict(list)
    for row in rows:
        account_id = row["account_id"]
        amount = row["amount"]
        accounts[account_id].append(amount)
    
    # Retrieving median
    account_median = {}
    for account_id, amounts in accounts.items():
        account_median[account_id] = median(amounts)
    
    # Flag anomalies
    for row in rows:
        account_id = row["account_id"]
        threshold = account_median[account_id] * 3 # Exceeds 3x median

        if row["amount"] > threshold:
            row["is_anomaly"] = True
            row["anomaly_reasons"].append(
                "Amount exceeds 3x account median"
            )

def flag_currency_mismatch(rows):
    domestic_brands = {"SWIGGY", "OLA", "IRCTC"}

    for row in rows:
        if (row["currency"] == "USD" and 
            row["merchant"].upper() in domestic_brands):
            row["is_anomaly"] = True
            row["anomaly_reasons"].append(
                "Domestic brand with currency as USD"
            )

def llm_category_classification(rows):
    system_prompt = """
        Classify each transaction into exactly one category.

        Categories:
        - Food
        - Shopping
        - Travel
        - Transport
        - Utilities
        - Cash Withdrawal
        - Entertainment
        - Other

        Return ONLY valid JSON.

        Format:
        [
        {
            "txn_id": "...",
            "category": "Food"
        }
        ]

        Do not include explanations or markdown.
    """

    uncat_rows = [
        row for row in rows if row["category"] == "Uncategorised"
    ]

    # Batch to send to llm
    batches = batch_rows(uncat_rows, 50)

    for batch in batches:
        payload = [
            {
                "txn_id": row["txn_id"],
                "merchant": row["merchant"],
                "amount": row["amount"],
                "status": row["status"]
            }
            for row in batch
        ]

        response = call_llm(system_prompt, payload)

        # Retry logic inside call_llm(), returns None if 3 tries fail
        if response is None:
            for row in batch:
                row["llm_failed"] = True
            continue

        # Lookup for llm response (as defined in the sys prompt)
        lookup = {
            item["txn_id"]: item["category"]
            for item in response
        }

        # Save llm response
        for row in batch:
            row["llm_failed"] = False
            row["llm_raw_response"] = json.dumps(response)

            if row["txn_id"] in lookup:
                row["llm_category"] = lookup[row["txn_id"]]
                row["category"] = lookup[row["txn_id"]]

def batch_rows(rows, size = 50):
    return [
        rows[i:i + size]
        for i in range(0, len(rows), size)
    ]

def call_llm(system_prompt: str, content):
    GEMINI_API_KEY = os.getenv("GEMINI_API_KEY")
    client = genai.Client(api_key=GEMINI_API_KEY)

    delay = 1
    for attempt in range(3):
        try:
            response = client.models.generate_content(
                model="gemini-2.5-flash",
                config={
                    "system_instruction": system_prompt,
                    "response_mime_type": "application/json"
                },
                contents=json.dumps(content)
            )

            if response.text is None:
                raise RuntimeError("No response returned by LLM")

            return json.loads(response.text)
        except Exception as e:
            print(f"LLM attempt {attempt + 1}/3 failed: {e}")

            if attempt < 2:
                time.sleep(delay)
                delay *= 2 # Exponential backoff
        
    return None

def save_transactions(rows, job_id: str):
    conn = get_conn()

    try:
        records = [
            (
                str(uuid4()), job_id, row["txn_id"], row["date"], row["merchant"], row["amount"], row["currency"],
                row["status"], row["category"], row["account_id"], row["is_anomaly"], row["anomaly_reason"],
                row.get("llm_category"), row.get("llm_raw_response"), row.get("llm_failed", False)
            )
            for row in rows
        ]

        with conn.cursor() as cur:
            cur.executemany(
                """
                INSERT INTO transactions (
                    id, job_id, txn_id, date, merchant, amount, currency,
                    status, category, account_id, is_anomaly, anomaly_reason,
                    llm_category, llm_raw_response, llm_failed
                )
                VALUES (
                    %s, %s, %s, %s, %s,
                    %s, %s, %s, %s, %s,
                    %s, %s, %s, %s, %s
                )
                """,
                records
            )

        conn.commit()
    finally:
        conn.close()

def create_summary(rows, job_id):
    system_prompt = """
        You are a financial analyst.

        Given the transaction statistics, produce ONLY JSON.

        Format:

        {
            "narrative": "...",
            "risk_level": "low"
        }

        Risk level must be exactly one of:
        low
        medium
        high

        Do not include markdown.
    """
    # preprocess stats to avoid burning tokens
    compiled_stats = preprocess_summary_stats(rows)

    response = call_llm(system_prompt, compiled_stats)

    summary = {
        **compiled_stats,
        "narrative": response["narrative"], # type: ignore
        "risk_level": response["risk_level"] # type: ignore
    }

    conn = get_conn()

    try:
        with conn.cursor() as cur:
            cur.execute(
                """
                INSERT INTO job_summaries (
                    id, job_id, total_spend_inr, total_spend_usd, top_merchants,
                    anomaly_count, narrative, risk_level
                )
                VALUES
                (%s, %s, %s, %s, %s, %s, %s, %s)
                """, (
                    str(uuid4()), job_id, summary["total_spend_inr"], summary["total_spend_usd"],
                    json.dumps(summary["top_merchants"]), summary["anomaly_count"], summary["narrative"], summary["risk_level"],
                )
            )
        conn.commit()
    finally:
        conn.close()

def preprocess_summary_stats(rows):
    total_spend_inr = 0
    total_spend_usd = 0

    merchants = Counter()

    anomaly_count = 0

    for row in rows:
        amount = row["amount"]

        if row["currency"] == "INR":
            total_spend_inr += amount
        elif row["currency"] == "USD":
            total_spend_usd += amount

        merchants[row["merchant"]] += amount

        if row["is_anomaly"]:
            anomaly_count += 1
        
        top_merchants = [
            {
                "merchant": merchant,
                "total": total
            }
            for merchant, total in merchants.most_common(3)
        ]
    
    return {
        "total_spend_inr": total_spend_inr,
        "total_spend_usd": total_spend_usd,
        "top_merchants": top_merchants, # type: ignore
        "anomaly_count": anomaly_count
    }

def complete_job(job_id: str, row_count_raw: int, row_count_clean: int):
    conn = get_conn()
    completed_at = datetime.now(UTC)

    try:
        with conn.cursor() as cur:
            cur.execute(
                """
                UPDATE jobs
                SET 
                    status = %s, 
                    row_count_raw = %s, 
                    row_count_clean = %s, 
                    completed_at = %s
                WHERE id = %s
                """, ("COMPLETED", row_count_raw, row_count_clean, completed_at, job_id,)
            )
        conn.commit()
    finally:
        conn.close()

def fail_job(job_id: str, error: str):
    conn = get_conn()
    completed_at = datetime.now(UTC)

    try:
        with conn.cursor() as cur:
            cur.execute(
                """
                UPDATE jobs
                SET 
                    status = %s, 
                    completed_at = %s, 
                    error_message = %s
                WHERE id = %s
                """, ("FAILED", completed_at, error, job_id,)
            )
        conn.commit()
    finally:
        conn.close()