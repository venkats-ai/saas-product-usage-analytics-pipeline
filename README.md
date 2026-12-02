Welcome to my project "SaaS Product Usage Analytics Pipeline"

---

# Goal

Extracting below mentioned insights from the events emitted in below mentioned json format by SaaS

# insights

1. dim_users_scd: user_id | plan | region | segment | valid_from | valid_to | is_current
2. fct_daily_metrics: metric_date | dau | total_events_count | new_users_count
3. agg_user_activity: user_id | first_seen_date | last_seen_date | total_events_count | active_days_count | unique_features_used_count
4. fct_feature_usage_daily: feature_name | usage_date | daily_usage_count | daily_unique_users_count

## Sample SaaS emitting json event:

{"event_id": "e001", "user_id": "u_2001", "event_ts": "2024-01-01T08:00:00Z", "event_name": "login", "plan": "free", "region": "IN-KA", "user_segment": "startup", "properties": {}}

{"event_id": "e002", "user_id": "u_2001", "event_ts": "2024-01-01T08:05:00Z", "event_name": "feature_used", "plan": "free", "region": "IN-KA", "user_segment": "startup", "properties": {"feature_name": "export_report"}}

{"event_id": "e003", "user_id": "u_2002", "event_ts": "2024-01-01T09:00:00Z", "event_name": "login", "plan": "free", "region": "US-NY", "user_segment": "individual", "properties": {}}

{"event_id": "e004", "user_id": "u_2002", "event_ts": "2024-01-01T09:10:00Z", "event_name": "feature_used", "plan": "free", "region": "US-NY", "user_segment": "individual", "properties": {"feature_name": "invite_team"}}

{"event_id": "e005", "user_id": "u_2003", "event_ts": "2024-01-01T10:00:00Z", "event_name": "login", "plan": "premium", "region": "IN-AP", "user_segment": "smb", "properties": {}}

{"event_id": "e006", "user_id": "u_2003", "event_ts": "2024-01-01T10:05:00Z", "event_name": "feature_used", "plan": "premium", "region": "IN-AP", "user_segment": "smb", "properties": {}}

{"event_id": "e007", "user_id": "u_2001", "event_ts": "2024-01-02T08:00:00Z", "event_name": "login", "plan": "free", "region": "IN-KA", "user_segment": "startup", "properties": {}}

{"event_id": "e002", "user_id": "u_2001", "event_ts": "2024-01-01T08:05:00Z", "event_name": "feature_used", "plan": "free", "region": "IN-KA", "user_segment": "startup", "properties": {"feature_name": "export_report"}}

{"event_id": "e009", "user_id": "u_2001", "event_ts": "2024-01-02T14:00:00Z", "event_name": "feature_used", "plan": "premium", "region": "IN-KA", "user_segment": "startup", "properties": {"feature_name": "export_report"}}

{"event_id": "e010", "user_id": "u_2002", "event_ts": "2024-01-02T09:00:00Z", "event_name": "login", "plan": "free", "region": "US-CA", "user_segment": "individual", "properties": {}}

{"event_id": "e011", "user_id": "u_2002", "event_ts": "2024-01-02T09:15:00Z", "event_name": "feature_used", "plan": "free", "region": "US-CA", "user_segment": "individual", "properties": {"feature_name": "dashboard_view"}}

{"event_id": "e012", "user_id": "u_2001", "event_ts": "2024-01-03T18:00:00Z", "event_name": "logout", "plan": "premium", "region": "IN-KA", "user_segment": "startup", "properties": {}}

{"event_id": "e013", "user_id": "u_2002", "event_ts": "2024-01-03T11:00:00Z", "event_name": "feature_used", "plan": "free", "region": "US-CA", "user_segment": "individual", "properties": {"feature_name": "invite_team"}}

{"event_id": "e014", "user_id": "u_2002", "event_ts": "2024-01-03T11:05:00Z", "event_name": "settings_updated", "plan": "free", "region": "US-CA", "user_segment": "individual", "properties": {}}

{"event_id": "e015", "user_id": "u_2001", "event_ts": "2024-01-01T07:00:00Z", "event_name": "page_view", "plan": "free", "region": "IN-KA", "user_segment": "startup", "properties": {}}

---

## Pipeline Skeleton


flowchart LR
    APP["Producer script<br/>NDJSON events"]
    S3[("S3 landing<br/>Immutable files<br/>Manifest: batch_id, file, record_count")]

    subgraph AF["Airflow in Docker — Control Plane"]
        A0["0. Initialize RUN_LOG<br/>STARTED"]
        A1["1. Wait for manifest"]
        A2["2. COPY INTO<br/>Manifest files, no FORCE<br/>ON_ERROR = CONTINUE"]
        A3["3. dbt build<br/>Classification + SCD2 + facts<br/>and tests"]
        A4["4. Reconcile batch counts<br/>Mark SUCCEEDED"]
        STATE["DAG run ends FAILED<br/>After retries exhausted"]
        FAIL["DAG-level on_failure_callback<br/>Mark FAILED"]

        A0 --> A1 --> A2 --> A3 --> A4
        STATE --> FAIL
    end

    subgraph SF["Snowflake — Data Plane"]
        STAGE["External stage<br/>Storage integration"]

        BRONZE[("BRONZE.RAW_EVENTS<br/>VARIANT<br/>filename, row number,<br/>content key, ingested_at,<br/>batch_id")]

        INGEST[("OPS.INGEST_AUDIT<br/>batch_id, file, checksum,<br/>expected_rows, parsed_rows,<br/>loaded_rows, query_id, status")]

        CLASSIFY["Classify<br/>Validate first, then deduplicate<br/>against existing Silver + current batch"]

        SILVER[("SILVER.STG_EVENTS<br/>Valid unique events")]

        DUPES[("SILVER.DUPLICATE_EVENTS<br/>Exact duplicate records")]

        QUAR[("QUARANTINE.ERROR_EVENTS<br/>Business-invalid records<br/>and conflicting event IDs")]

        FACTS[("GOLD.FACTS<br/>+ AGGREGATES")]

        CHANGES["Extract user state-change events<br/>LAG detects changed attributes"]

        SCD[("GOLD.DIM_USERS_SCD2<br/>LEAD derives valid_to")]

        LOG[("OPS.RUN_LOG<br/>run_id, batch_id, status,<br/>counts, timestamps,<br/>reconciliation result")]

        STAGE --> BRONZE --> CLASSIFY

        CLASSIFY -->|Valid and unique| SILVER
        CLASSIFY -->|Valid duplicate| DUPES
        CLASSIFY -->|Invalid or conflicting| QUAR

        SILVER --> FACTS
        SILVER --> CHANGES --> SCD
    end

    APP --> S3 --> STAGE

    A0 -. Initialize STARTED .-> LOG

    A2 -. Persist COPY output<br/>and recover missing audit .-> INGEST

    A3 -. Execute dbt models .-> CLASSIFY
    A3 -. Build .-> FACTS
    A3 -. Build .-> SCD

    A4 -. Read manifest .-> S3
    A4 -. Read per-file outcomes .-> INGEST
    A4 -. Reconcile .-> BRONZE
    A4 -. Reconcile .-> SILVER
    A4 -. Reconcile .-> DUPES
    A4 -. Reconcile .-> QUAR

    A4 -->|Record SUCCEEDED| LOG
    FAIL -->|Record FAILED| LOG
