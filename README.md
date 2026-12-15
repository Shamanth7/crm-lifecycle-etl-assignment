# CRM Lifecycle ETL Assignment

ETL pipeline that cleans CRM data, classifies leads into lifecycle stages, and routes them to the right team work queues.

## Quick Start

```bash
# 1. Install dependencies
pip install duckdb

# 2. Run pipeline (uses reference date 2026-11-16)
python src/etl.py

# 3. Run tests
python -m pytest tests/ -v

# 4. Query analytics (requires duckdb CLI or Python)
python -c "
import duckdb
conn = duckdb.connect('warehouse.duckdb')
for q in open('sql/analytics.sql').read().split(';'):
    q = q.strip()
    if q and not q.startswith('--'):
        try:
            print('>>>', q[:80])
            print(conn.execute(q).df())
        except: pass
"
```

## Project Structure

```
crm-lifecycle-etl-assignment/
├── config/
│   └── routing_rules.json      # Lead score weights, thresholds, team mapping, precedence
├── data/
│   └── raw/                    # Input CSV files (leads, activities, opportunities, orders, tickets)
├── docs/
│   ├── lifecycle_design.md     # Part A: Stage definitions, team ownership, business rules
│   └── decisions.md            # Assumptions, trade-offs, rule-change handling
├── output/                     # Generated team queues + rejects.csv
├── sql/
│   └── analytics.sql           # Part C: 5 analytical queries + results
├── src/
│   └── etl.py                  # Main pipeline (extract, transform, classify, load)
├── tests/
│   └── test_etl.py             # Unit tests for parsing, classification, config
├── warehouse.duckdb            # Local analytical warehouse (created on run)
└── README.md                   # This file
```

## Pipeline Overview

### Extract
Reads 5 CSV files from `data/raw/`:
- `leads.csv` (259 rows)
- `activities.csv` (963 rows)
- `opportunities.csv` (99 rows)
- `orders.csv` (68 rows)
- `tickets.csv` (82 rows)

### Transform
1. **Parse & Validate**: Dates (3 formats), currency (`$5,000` → 5000), emails, countries, statuses
2. **Deduplicate**: By normalized email (primary) or name+company hash (fallback)
3. **Quarantine**: Invalid dates, future activities, duplicate activity_ids, parse failures — **with reason**
4. **Enrich**: Lead score from activities, customer flags, contract dates, open opps, high-severity tickets
5. **Classify**: Rule-based lifecycle stage assignment with explicit precedence

### Load
- **Warehouse**: DuckDB with 7 tables (leads, classifications, activities, opportunities, orders, tickets, quarantine, pipeline_runs)
- **Team Queues**: One CSV per team in `output/queue_<Team>.csv`
- **Rejects**: `output/rejects.csv` with every quarantined record + reason

### Idempotency
- Primary keys on all warehouse tables (`INSERT OR REPLACE`)
- Re-running produces identical results
- `pipeline_runs` table logs every execution with row counts

## Lifecycle Stages & Teams

| Stage | Team | Priority | Entry Condition |
|-------|------|----------|-----------------|
| Customer Renewal Window | Renewals | P0 | Contract ends in ≤90 days |
| Customer At Risk | Customer Success | P0 | High-severity ticket OR contract ends in ≤30 days |
| Customer Onboarding | Customer Success | P1 | First order ≤30 days ago |
| Opportunity (Negotiation) | Enterprise Sales | P1 | Open opp in Negotiation |
| SQL | Inside Sales | P2 | Open opp (Qual/Prop) OR score≥60 + recent activity |
| Customer Active | Account Management | P3 | Customer, >30 days since first order |
| Win-back | Win-back | P2 | Former customer, contract lapsed |
| MQL | Marketing Nurture | P3 | Score ≥30 |
| Reactivation | Inside Sales | P2 | Recent activity after dormancy |
| Subscriber | Marketing Nurture | P4 | Valid email, no other qualification |
| Dormant | Marketing Nurture | P4 | No activity >180 days |
| Lost | Win-back | P5 | Lead status Lost/Disqualified |

**Precedence**: Renewal Window > At Risk > Onboarding > Opportunity > SQL > Active > Win-back > MQL > Reactivation > Subscriber > Dormant > Lost

## Configuration

All thresholds, weights, and routing rules in `config/routing_rules.json`:
- `lead_score_weights`: Activity type → points
- `thresholds`: MQL/SQL scores, dormancy days, renewal window, onboarding period
- `precedence_order`: Stage priority list
- `team_mapping` / `priority_mapping`: Stage → team/priority

**Rule changes without history rewrite**: Update JSON, re-run pipeline. Classifications table stores `rule_version` hash for audit.

## Outputs

### Team Queue Files (`output/`)
- `queue_Renewals.csv`
- `queue_Customer_Success_Onboarding.csv`
- `queue_Enterprise_Sales.csv`
- `queue_Inside_Sales.csv`
- `queue_Account_Management.csv`
- `queue_Win_back.csv`
- `queue_Marketing_Nurture.csv`
- `queue_Service.csv` (if any)

Each queue sorted by priority (P0 first) then lead score descending.

### Rejects File (`output/rejects.csv`)
Every quarantined record with: `source_file`, `row_number`, `original_data` (JSON), `reject_reason`

### Warehouse (`warehouse.duckdb`)
Query with DuckDB CLI or Python:
```bash
duckdb warehouse.duckdb
```

## Tests

```bash
python -m pytest tests/ -v
```

Covers:
- Date parsing (3 formats)
- Currency parsing
- Email/country/status normalization
- Deduplication keys
- Config loading
- Classification rules (12 test cases for precedence)

## Analytics (Part C)

Run `sql/analytics.sql` against warehouse for:
1. Lead count per lifecycle stage
2. Workload per team & priority
3. CLV in renewal window
4. Lead source conversion rate (SQL-or-better)
5. High-severity tickets ranked by customer value

## Operational Notes

### Nightly Production Run
- Schedule via cron/Airflow/Dagster
- Pass reference date as parameter (not `date.today()`)
- Alert if: quarantine rate >5%, row count deviates >20% from 7-day avg
- SLA: complete within 30 minutes

### Bad Run Detection
- Check `pipeline_runs` table for failed status
- Monitor quarantine spike
- Compare stage distributions to baseline

### Rule Change (e.g., SQL threshold 60→70)
1. Update `config/routing_rules.json`
2. Re-run pipeline (idempotent, reclassifies all leads)
3. `rule_version` hash tracks which rules applied
4. For history: add `stage_history` table (SCD Type 2) — see `docs/decisions.md`

## Data Quality Decisions

See `docs/decisions.md` for:
- Email as primary deduplication key
- Heuristic onboarding completion (30 days)
- Static lead score weights (explainable)
- Single-stage assignment (requirement)
- DuckDB for zero-config warehouse

## Time Box

Built within 4-6 hour target. See `docs/decisions.md` for what I'd add with more time.