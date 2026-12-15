# Decisions, Assumptions & Trade-offs

## Key Assumptions

1. **Reference Date**: All date comparisons use 2026-11-16 as "today" (passed as parameter).
2. **Person Identity**: Email (normalized: lowercase, trimmed) is the primary deduplication key. Leads without email use `first_name + last_name + company` fuzzy match.
3. **Lead Score**: Activity-based only (no demographic/firmographic). Weights justified in lifecycle_design.md.
4. **Onboarding Complete**: Heuristic—30 days after first order date. No explicit onboarding tracker in data.
5. **Currency**: All amounts in USD. Parsed by stripping `$`, `,` and casting to float.
6. **Date Parsing**: Handles `YYYY-MM-DD`, `DD/MM/YYYY`, `DD-Mon-YYYY` (e.g., 30-Oct-2026). Invalid dates → quarantine.
7. **Country Normalization**: Maps common variants (US/USA/United States → USA, UK/United Kingdom → GBR) to ISO-3 codes.
8. **Activity Deduplication**: Duplicate `activity_id` rows removed (keep first).
9. **Future Dates**: Activities with `activity_date > today` quarantined (data quality issue).
10. **Quarantine Policy**: No silent drops. Every rejected row written to `output/rejects.csv` with `reject_reason`.

## Trade-offs

| Decision | Trade-off | Rationale |
|----------|-----------|-----------|
| Email-only dedup | Misses leads with no email but same person | Simplicity; email is most reliable key in data |
| Heuristic onboarding | May misclassify some customers | No onboarding milestone data available |
| Static lead score weights | Not ML-optimized | Transparent, explainable, adjustable via config |
| Single-stage assignment | Loses multi-stage context | Requirement: "exactly one lifecycle stage" |
| DuckDB warehouse | Not production-grade (Snowflake/BigQuery) | Lightweight, zero-config, SQL-compatible |

## Rule Change Handling (No History Rewrite)

- **Lead score threshold change** (e.g., SQL 60→70): Thresholds stored in `config/routing_rules.json`. Pipeline reads at runtime. Re-running reclassifies all leads—no history rewrite needed because we store *current* classification only.
- **For historical tracking**: Add `stage_history` table with `(lead_id, stage, team, classified_at, rule_version)`. New classifications append; old preserved.
- **Rule versioning**: Each pipeline run logs `rule_version` (hash of config). Analytics can filter by version.

## What I'd Do With More Time

1. **Incremental Loading**: Track `last_processed_timestamp` per source file; only process new/changed rows using file mtime or CDC columns.
2. **Config-Driven Rules**: Move all thresholds, weights, precedence to `config/rules.yaml` with schema validation.
3. **Daily Snapshots**: SCD Type 2 `lead_stage_snapshots` table with `valid_from`/`valid_to` to reconstruct lead journey.
4. **Data Quality Dashboard**: Metrics on quarantine rates, duplicate rates, parse failure rates per column.
5. **Alerting**: Fail pipeline if quarantine rate > 5% or row counts deviate >20% from 7-day average.
6. **Tests**: Property-based tests for date parsing, contract test for routing precedence.
7. **Orchestration**: Airflow/Dagster DAG with retries, SLA, Slack alerts.