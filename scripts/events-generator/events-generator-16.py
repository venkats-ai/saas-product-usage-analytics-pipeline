import json

# ============================================================
# CONFIG
# ============================================================

FILE_NAME = "scd2_cdc_test_events.json"


# ============================================================
# TEST EVENTS
# ============================================================

events = [

    {
        "event_id": "e001",
        "user_id": "u_2001",
        "event_ts": "2024-01-01T08:00:00Z",
        "event_name": "login",
        "plan": "free",
        "region": "IN-KA",
        "user_segment": "startup",
        "properties": {}
    },

    {
        "event_id": "e002",
        "user_id": "u_2001",
        "event_ts": "2024-01-01T08:05:00Z",
        "event_name": "feature_used",
        "plan": "free",
        "region": "IN-KA",
        "user_segment": "startup",
        "properties": {
            "feature_name": "export_report"
        }
    },

    {
        "event_id": "e003",
        "user_id": "u_2002",
        "event_ts": "2024-01-01T09:00:00Z",
        "event_name": "login",
        "plan": "free",
        "region": "US-NY",
        "user_segment": "individual",
        "properties": {}
    },

    {
        "event_id": "e004",
        "user_id": "u_2002",
        "event_ts": "2024-01-01T09:10:00Z",
        "event_name": "feature_used",
        "plan": "free",
        "region": "US-NY",
        "user_segment": "individual",
        "properties": {
            "feature_name": "invite_team"
        }
    },

    {
        "event_id": "e005",
        "user_id": "u_2003",
        "event_ts": "2024-01-01T10:00:00Z",
        "event_name": "login",
        "plan": "premium",
        "region": "IN-AP",
        "user_segment": "smb",
        "properties": {}
    },

    {
        "event_id": "e006",
        "user_id": "u_2003",
        "event_ts": "2024-01-01T10:05:00Z",
        "event_name": "feature_used",
        "plan": "premium",
        "region": "IN-AP",
        "user_segment": "smb",
        "properties": {}
    },

    {
        "event_id": "e007",
        "user_id": "u_2001",
        "event_ts": "2024-01-02T08:00:00Z",
        "event_name": "login",
        "plan": "free",
        "region": "IN-KA",
        "user_segment": "startup",
        "properties": {}
    },

    # --------------------------------------------------------
    # INTENTIONAL DUPLICATE OF e002
    # --------------------------------------------------------

    {
        "event_id": "e002",
        "user_id": "u_2001",
        "event_ts": "2024-01-01T08:05:00Z",
        "event_name": "feature_used",
        "plan": "free",
        "region": "IN-KA",
        "user_segment": "startup",
        "properties": {
            "feature_name": "export_report"
        }
    },

    # --------------------------------------------------------
    # SCD2 CHANGE:
    # u_2001 plan changes free -> premium
    # --------------------------------------------------------

    {
        "event_id": "e009",
        "user_id": "u_2001",
        "event_ts": "2024-01-02T14:00:00Z",
        "event_name": "feature_used",
        "plan": "premium",
        "region": "IN-KA",
        "user_segment": "startup",
        "properties": {
            "feature_name": "export_report"
        }
    },

    # --------------------------------------------------------
    # SCD2 CHANGE:
    # u_2002 region changes US-NY -> US-CA
    # --------------------------------------------------------

    {
        "event_id": "e010",
        "user_id": "u_2002",
        "event_ts": "2024-01-02T09:00:00Z",
        "event_name": "login",
        "plan": "free",
        "region": "US-CA",
        "user_segment": "individual",
        "properties": {}
    },

    {
        "event_id": "e011",
        "user_id": "u_2002",
        "event_ts": "2024-01-02T09:15:00Z",
        "event_name": "feature_used",
        "plan": "free",
        "region": "US-CA",
        "user_segment": "individual",
        "properties": {
            "feature_name": "dashboard_view"
        }
    },

    {
        "event_id": "e012",
        "user_id": "u_2001",
        "event_ts": "2024-01-03T18:00:00Z",
        "event_name": "logout",
        "plan": "premium",
        "region": "IN-KA",
        "user_segment": "startup",
        "properties": {}
    },

    {
        "event_id": "e013",
        "user_id": "u_2002",
        "event_ts": "2024-01-03T11:00:00Z",
        "event_name": "feature_used",
        "plan": "free",
        "region": "US-CA",
        "user_segment": "individual",
        "properties": {
            "feature_name": "invite_team"
        }
    },

    {
        "event_id": "e014",
        "user_id": "u_2002",
        "event_ts": "2024-01-03T11:05:00Z",
        "event_name": "settings_updated",
        "plan": "free",
        "region": "US-CA",
        "user_segment": "individual",
        "properties": {}
    },

    # --------------------------------------------------------
    # INTENTIONAL LATE / OUT-OF-ORDER EVENT
    # Physically last, but event_ts is earliest
    # --------------------------------------------------------

    {
        "event_id": "e015",
        "user_id": "u_2001",
        "event_ts": "2024-01-01T07:00:00Z",
        "event_name": "page_view",
        "plan": "free",
        "region": "IN-KA",
        "user_segment": "startup",
        "properties": {}
    }
]


# ============================================================
# WRITE AS NDJSON
# ============================================================

with open(FILE_NAME, "w", encoding="utf-8") as f:
    for event in events:
        f.write(json.dumps(event) + "\n")


# ============================================================
# VALIDATION
# ============================================================

unique_event_ids = {event["event_id"] for event in events}

print(f"File generated: {FILE_NAME}")
print(f"Physical records: {len(events)}")
print(f"Unique event_ids: {len(unique_event_ids)}")
print(f"Duplicate records: {len(events) - len(unique_event_ids)}")