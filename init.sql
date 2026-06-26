CREATE TABLE jobs (
    id UUID PRIMARY KEY,
    filename TEXT,
    status TEXT,
    row_count_raw INTEGER,
    row_count_clean INTEGER,
    created_at TIMESTAMP,
    completed_at TIMESTAMP,
    error_message TEXT
);

CREATE TABLE transactions (
    id UUID PRIMARY KEY,
    job_id UUID REFERENCES jobs(id),
    txn_id TEXT,
    date DATE,
    merchant TEXT,
    amount NUMERIC(12, 2),
    currency TEXT,
    status TEXT,
    category TEXT,
    account_id TEXT,
    is_anomaly BOOLEAN,
    anomaly_reason TEXT,
    llm_category TEXT,
    llm_raw_response TEXT,
    llm_failed BOOLEAN
);

CREATE TABLE job_summaries (
    id UUID PRIMARY KEY,
    job_id UUID REFERENCES jobs(id),
    total_spend_inr NUMERIC(12, 2),
    total_spend_usd NUMERIC(12, 2),
    top_merchants JSONB,
    anomaly_count INTEGER,
    narrative TEXT,
    risk_level TEXT
)