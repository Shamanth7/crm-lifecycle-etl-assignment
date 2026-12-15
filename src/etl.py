#!/usr/bin/env python3
"""
CRM Lifecycle ETL Pipeline
Extracts, transforms, classifies, and routes CRM leads to team work queues.
"""

import csv
import json
import logging
import hashlib
from datetime import datetime, date, timedelta
from pathlib import Path
from typing import Any, Dict, List, Optional, Tuple
from dataclasses import dataclass, asdict
import duckdb
import re

# ─── Configuration ────────────────────────────────────────────────────────

REFERENCE_DATE = date(2026, 11, 16)  # "Today" - fixed for reproducibility
CONFIG_PATH = Path(__file__).parent.parent / "config" / "routing_rules.json"
DATA_DIR = Path(__file__).parent.parent / "data" / "raw"
OUTPUT_DIR = Path(__file__).parent.parent / "output"
WAREHOUSE_PATH = Path(__file__).parent.parent / "warehouse.duckdb"

OUTPUT_DIR.mkdir(exist_ok=True)

# ─── Logging ──────────────────────────────────────────────────────────────

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)-8s | %(message)s",
    datefmt="%H:%M:%S"
)
log = logging.getLogger("etl")

# ─── Data Classes ─────────────────────────────────────────────────────────

@dataclass
class Lead:
    lead_id: str
    first_name: str
    last_name: str
    email: str
    phone: str
    company: str
    company_size: Optional[int]
    industry: str
    country: str
    source: str
    lead_status: str
    created_date: Optional[date]
    owner: str
    # Derived
    norm_email: str = ""
    dedup_key: str = ""
    is_customer: bool = False
    first_order_date: Optional[date] = None
    latest_contract_end: Optional[date] = None
    total_orders: int = 0
    total_revenue: float = 0.0
    lead_score: int = 0
    latest_activity_date: Optional[date] = None
    has_open_opportunity: bool = False
    open_opp_stage: str = ""
    open_opp_amount: float = 0.0
    has_high_severity_ticket: bool = False
    open_ticket_count: int = 0

@dataclass
class Classification:
    lead_id: str
    stage: str
    team: str
    priority: str
    reason: str
    rule_version: str

@dataclass
class QuarantineRecord:
    source_file: str
    row_number: int
    original_data: Dict[str, str]
    reject_reason: str

# ─── Utility Functions ────────────────────────────────────────────────────

def parse_date(date_str: str) -> Optional[date]:
    """Parse date from multiple formats: YYYY-MM-DD, DD/MM/YYYY, DD-Mon-YYYY."""
    if not date_str or not date_str.strip():
        return None
    s = date_str.strip()
    formats = [
        "%Y-%m-%d",
        "%d/%m/%Y",
        "%d-%b-%Y",
        "%d-%B-%Y",
    ]
    for fmt in formats:
        try:
            return datetime.strptime(s, fmt).date()
        except ValueError:
            continue
    return None


def parse_currency(amount_str: str) -> Optional[float]:
    """Parse currency string like '$5,000' to float."""
    if not amount_str or not amount_str.strip():
        return None
    s = amount_str.strip().replace("$", "").replace(",", "").replace(" ", "")
    try:
        return float(s)
    except ValueError:
        return None


def normalize_email(email: str) -> str:
    """Normalize email for deduplication."""
    if not email:
        return ""
    return email.strip().lower()


def normalize_country(country: str) -> str:
    """Map common country variants to ISO-3 codes."""
    if not country:
        return ""
    c = country.strip().upper()
    mapping = {
        "US": "USA", "USA": "USA", "UNITED STATES": "USA", "UNITED STATES OF AMERICA": "USA",
        "UK": "GBR", "GB": "GBR", "UNITED KINGDOM": "GBR", "GREAT BRITAIN": "GBR",
        "CA": "CAN", "CANADA": "CAN",
        "AU": "AUS", "AUSTRALIA": "AUS",
        "DE": "DEU", "GERMANY": "DEU",
        "FR": "FRA", "FRANCE": "FRA",
        "IN": "IND", "INDIA": "IND",
        "SG": "SGP", "SINGAPORE": "SGP",
    }
    return mapping.get(c, c[:3].upper() if len(c) >= 3 else "UNK")


def normalize_status(status: str) -> str:
    """Normalize lead/opportunity/ticket status."""
    if not status:
        return ""
    return status.strip().title()


def generate_dedup_key(lead: Lead) -> str:
    """Generate deduplication key: email preferred, else name+company."""
    if lead.norm_email:
        return f"email:{lead.norm_email}"
    name = f"{lead.first_name.strip().lower()}{lead.last_name.strip().lower()}"
    company = lead.company.strip().lower() if lead.company else ""
    return f"nameco:{hashlib.md5(f'{name}{company}'.encode()).hexdigest()[:12]}"


def load_config() -> Dict:
    """Load routing rules configuration."""
    with open(CONFIG_PATH) as f:
        return json.load(f)


def get_rule_version(config: Dict) -> str:
    """Generate hash of config for version tracking."""
    return hashlib.md5(json.dumps(config, sort_keys=True).encode()).hexdigest()[:8]


# ─── Extract ──────────────────────────────────────────────────────────────

def extract_leads() -> Tuple[List[Lead], List[QuarantineRecord]]:
    """Extract and initially parse leads.csv."""
    leads = []
    quarantine = []
    path = DATA_DIR / "leads.csv"

    with open(path, newline="", encoding="utf-8") as f:
        reader = csv.DictReader(f)
        for i, row in enumerate(reader, start=2):  # 1-indexed + header
            try:
                lead = Lead(
                    lead_id=row["lead_id"].strip(),
                    first_name=row["first_name"].strip(),
                    last_name=row["last_name"].strip(),
                    email=row["email"].strip(),
                    phone=row["phone"].strip(),
                    company=row["company"].strip(),
                    company_size=int(row["company_size"]) if row["company_size"].strip() else None,
                    industry=row["industry"].strip(),
                    country=normalize_country(row["country"]),
                    source=row["source"].strip(),
                    lead_status=normalize_status(row["lead_status"]),
                    created_date=parse_date(row["created_date"]),
                    owner=row["owner"].strip(),
                )
                lead.norm_email = normalize_email(lead.email)
                lead.dedup_key = generate_dedup_key(lead)
                leads.append(lead)
            except Exception as e:
                quarantine.append(QuarantineRecord(
                    source_file="leads.csv",
                    row_number=i,
                    original_data=dict(row),
                    reject_reason=f"Parse error: {e}"
                ))

    log.info(f"Extracted {len(leads)} leads, {len(quarantine)} quarantined")
    return leads, quarantine


def extract_activities() -> Tuple[List[Dict], List[QuarantineRecord]]:
    """Extract activities.csv."""
    activities = []
    quarantine = []
    path = DATA_DIR / "activities.csv"

    seen_activity_ids = set()

    with open(path, newline="", encoding="utf-8") as f:
        reader = csv.DictReader(f)
        for i, row in enumerate(reader, start=2):
            aid = row["activity_id"].strip()
            if aid in seen_activity_ids:
                quarantine.append(QuarantineRecord(
                    source_file="activities.csv",
                    row_number=i,
                    original_data=dict(row),
                    reject_reason=f"Duplicate activity_id: {aid}"
                ))
                continue
            seen_activity_ids.add(aid)

            try:
                activity_date = parse_date(row["activity_date"])
                if activity_date and activity_date > REFERENCE_DATE:
                    quarantine.append(QuarantineRecord(
                        source_file="activities.csv",
                        row_number=i,
                        original_data=dict(row),
                        reject_reason=f"Future activity_date: {activity_date} > {REFERENCE_DATE}"
                    ))
                    continue

                activities.append({
                    "activity_id": aid,
                    "lead_id": row["lead_id"].strip(),
                    "activity_type": row["activity_type"].strip().lower(),
                    "activity_date": activity_date,
                })
            except Exception as e:
                quarantine.append(QuarantineRecord(
                    source_file="activities.csv",
                    row_number=i,
                    original_data=dict(row),
                    reject_reason=f"Parse error: {e}"
                ))

    log.info(f"Extracted {len(activities)} activities, {len(quarantine)} quarantined")
    return activities, quarantine


def extract_opportunities() -> Tuple[List[Dict], List[QuarantineRecord]]:
    """Extract opportunities.csv."""
    opps = []
    quarantine = []
    path = DATA_DIR / "opportunities.csv"

    with open(path, newline="", encoding="utf-8") as f:
        reader = csv.DictReader(f)
        for i, row in enumerate(reader, start=2):
            try:
                opps.append({
                    "opp_id": row["opp_id"].strip(),
                    "lead_id": row["lead_id"].strip(),
                    "stage": normalize_status(row["stage"]),
                    "amount": parse_currency(row["amount"]),
                    "close_date": parse_date(row["close_date"]),
                })
            except Exception as e:
                quarantine.append(QuarantineRecord(
                    source_file="opportunities.csv",
                    row_number=i,
                    original_data=dict(row),
                    reject_reason=f"Parse error: {e}"
                ))

    log.info(f"Extracted {len(opps)} opportunities, {len(quarantine)} quarantined")
    return opps, quarantine


def extract_orders() -> Tuple[List[Dict], List[QuarantineRecord]]:
    """Extract orders.csv."""
    orders = []
    quarantine = []
    path = DATA_DIR / "orders.csv"

    with open(path, newline="", encoding="utf-8") as f:
        reader = csv.DictReader(f)
        for i, row in enumerate(reader, start=2):
            try:
                orders.append({
                    "order_id": row["order_id"].strip(),
                    "lead_id": row["lead_id"].strip(),
                    "order_date": parse_date(row["order_date"]),
                    "amount": parse_currency(row["amount"]),
                    "contract_end_date": parse_date(row["contract_end_date"]),
                })
            except Exception as e:
                quarantine.append(QuarantineRecord(
                    source_file="orders.csv",
                    row_number=i,
                    original_data=dict(row),
                    reject_reason=f"Parse error: {e}"
                ))

    log.info(f"Extracted {len(orders)} orders, {len(quarantine)} quarantined")
    return orders, quarantine


def extract_tickets() -> Tuple[List[Dict], List[QuarantineRecord]]:
    """Extract tickets.csv."""
    tickets = []
    quarantine = []
    path = DATA_DIR / "tickets.csv"

    with open(path, newline="", encoding="utf-8") as f:
        reader = csv.DictReader(f)
        for i, row in enumerate(reader, start=2):
            try:
                tickets.append({
                    "ticket_id": row["ticket_id"].strip(),
                    "lead_id": row["lead_id"].strip(),
                    "opened_date": parse_date(row["opened_date"]),
                    "status": normalize_status(row["status"]),
                    "severity": normalize_status(row["severity"]),
                })
            except Exception as e:
                quarantine.append(QuarantineRecord(
                    source_file="tickets.csv",
                    row_number=i,
                    original_data=dict(row),
                    reject_reason=f"Parse error: {e}"
                ))

    log.info(f"Extracted {len(tickets)} tickets, {len(quarantine)} quarantined")
    return tickets, quarantine


# ─── Transform: Deduplication ─────────────────────────────────────────────

def deduplicate_leads(leads: List[Lead], quarantine: List[QuarantineRecord]) -> Tuple[List[Lead], List[QuarantineRecord]]:
    """Deduplicate leads by dedup_key (email preferred). Keep first occurrence."""
    seen = {}
    deduped = []
    dup_count = 0

    for lead in leads:
        key = lead.dedup_key
        if key in seen:
            # Quarantine duplicate
            quarantine.append(QuarantineRecord(
                source_file="leads.csv (dedup)",
                row_number=0,
                original_data={"lead_id": lead.lead_id, "dedup_key": key, "original_lead_id": seen[key].lead_id},
                reject_reason=f"Duplicate lead (key={key}), keeping first: {seen[key].lead_id}"
            ))
            dup_count += 1
        else:
            seen[key] = lead
            deduped.append(lead)

    log.info(f"Deduplicated: {len(leads)} → {len(deduped)} leads ({dup_count} duplicates quarantined)")
    return deduped, quarantine


# ─── Transform: Enrichment ────────────────────────────────────────────────

def enrich_leads(
    leads: List[Lead],
    activities: List[Dict],
    opportunities: List[Dict],
    orders: List[Dict],
    tickets: List[Dict],
    config: Dict
) -> List[Lead]:
    """Enrich leads with computed fields from child tables."""

    # Build lookup maps
    acts_by_lead = {}
    for a in activities:
        acts_by_lead.setdefault(a["lead_id"], []).append(a)

    opps_by_lead = {}
    for o in opportunities:
        opps_by_lead.setdefault(o["lead_id"], []).append(o)

    orders_by_lead = {}
    for o in orders:
        orders_by_lead.setdefault(o["lead_id"], []).append(o)

    tickets_by_lead = {}
    for t in tickets:
        tickets_by_lead.setdefault(t["lead_id"], []).append(t)

    weights = config["lead_score_weights"]
    thresholds = config["thresholds"]

    for lead in leads:
        # --- Activities & Lead Score ---
        lead_acts = acts_by_lead.get(lead.lead_id, [])
        score = 0
        latest_act_date = None

        for a in lead_acts:
            w = weights.get(a["activity_type"], 0)
            score += w
            if a["activity_date"]:
                if latest_act_date is None or a["activity_date"] > latest_act_date:
                    latest_act_date = a["activity_date"]

        lead.lead_score = score
        lead.latest_activity_date = latest_act_date

        # --- Opportunities ---
        lead_opps = opps_by_lead.get(lead.lead_id, [])
        open_opps = [o for o in lead_opps if o["stage"] in ("Qualification", "Proposal", "Negotiation")]
        if open_opps:
            lead.has_open_opportunity = True
            # Highest stage priority: Negotiation > Proposal > Qualification
            stage_priority = {"Negotiation": 3, "Proposal": 2, "Qualification": 1}
            lead.open_opp_stage = max(open_opps, key=lambda o: stage_priority.get(o["stage"], 0))["stage"]
            lead.open_opp_amount = sum(o["amount"] or 0 for o in open_opps)

        # --- Orders ---
        lead_orders = orders_by_lead.get(lead.lead_id, [])
        if lead_orders:
            lead.is_customer = True
            lead.total_orders = len(lead_orders)
            lead.total_revenue = sum(o["amount"] or 0 for o in lead_orders)
            lead.first_order_date = min(o["order_date"] for o in lead_orders if o["order_date"])
            contract_ends = [o["contract_end_date"] for o in lead_orders if o["contract_end_date"]]
            if contract_ends:
                lead.latest_contract_end = max(contract_ends)

        # --- Tickets ---
        lead_tickets = tickets_by_lead.get(lead.lead_id, [])
        open_tickets = [t for t in lead_tickets if t["status"] in ("Open", "Pending", "Escalated")]
        lead.open_ticket_count = len(open_tickets)
        lead.has_high_severity_ticket = any(
            t["status"] == "Escalated" or t["severity"] == "High" for t in open_tickets
        )

    log.info(f"Enriched {len(leads)} leads with activities, opportunities, orders, tickets")
    return leads


# ─── Classify & Route ─────────────────────────────────────────────────────

def classify_lead(lead: Lead, config: Dict, rule_version: str) -> Classification:
    """Classify a single lead into exactly one lifecycle stage and team."""
    thresholds = config["thresholds"]
    team_map = config["team_mapping"]
    priority_map = config["priority_mapping"]

    today = REFERENCE_DATE
    is_customer = lead.is_customer
    has_open_opp = lead.has_open_opportunity
    open_opp_stage = lead.open_opp_stage
    latest_contract_end = lead.latest_contract_end
    first_order_date = lead.first_order_date
    latest_activity = lead.latest_activity_date
    lead_score = lead.lead_score
    lead_status = lead.lead_status.lower()
    has_high_ticket = lead.has_high_severity_ticket

    # --- Stage Evaluation (evaluate ALL stages independently, then apply precedence) ---
    qualifying = []

    # Customer stages
    if is_customer and latest_contract_end:
        days_to_renewal = (latest_contract_end - today).days
        days_since_first_order = (today - first_order_date).days if first_order_date else 999

        if 0 <= days_to_renewal <= thresholds["renewal_window_days"]:
            qualifying.append("customer_renewal_window")

        if has_high_ticket or (0 <= days_to_renewal <= thresholds["at_risk_contract_days"]):
            qualifying.append("customer_at_risk")

        # Onboarding vs Active vs Winback (lapsed)
        if latest_contract_end < today:
            # Lapsed customer -> winback (handled below)
            pass
        elif days_since_first_order <= thresholds["onboarding_days"]:
            qualifying.append("customer_onboarding")
        else:
            qualifying.append("customer_active")

    # Opportunity stage
    if has_open_opp and open_opp_stage == "Negotiation":
        qualifying.append("opportunity")

    # SQL
    if (has_open_opp and open_opp_stage in ("Qualification", "Proposal")) or \
       (lead_score >= thresholds["sql_min_score"] and latest_activity and
        (today - latest_activity).days <= 30):
        qualifying.append("sql")

    # Win-back (former customer, lapsed contract)
    if is_customer and latest_contract_end and latest_contract_end < today:
        qualifying.append("winback")

    # MQL
    if lead_score >= thresholds["mql_min_score"]:
        qualifying.append("mql")

    # Reactivation (recent activity after dormancy, not a customer, no open opp)
    if latest_activity and (today - latest_activity).days <= thresholds["reactivation_days"]:
        if not is_customer and not has_open_opp and lead_score < thresholds["mql_min_score"]:
            qualifying.append("reactivation")

    # Dormant (had activity but none > 180 days, not customer, no open opp)
    if latest_activity and not is_customer and not has_open_opp:
        days_inactive = (today - latest_activity).days
        if days_inactive > thresholds["dormant_days"]:
            qualifying.append("dormant")

    # Lost (lead status lost/disqualified, not a customer)
    if lead_status in ("lost", "disqualified") and not is_customer:
        qualifying.append("lost")

    # Subscriber (default: valid email, no other qualification)
    if lead.norm_email and not qualifying:
        qualifying.append("subscriber")

    # --- Apply Precedence ---
    precedence = config["precedence_order"]
    final_stage = "subscriber"  # default

    for stage in precedence:
        if stage in qualifying:
            final_stage = stage
            break

    # --- Build Reason ---
    reason_parts = []
    if final_stage == "customer_renewal_window":
        reason_parts.append(f"Contract ends in {days_to_renewal} days (renewal window)")
    elif final_stage == "customer_at_risk":
        if has_high_ticket:
            reason_parts.append("High-severity open ticket")
        if latest_contract_end and (latest_contract_end - today).days <= thresholds["at_risk_contract_days"]:
            reason_parts.append(f"Contract ends in {(latest_contract_end - today).days} days")
    elif final_stage == "customer_onboarding":
        reason_parts.append(f"New customer, {days_since_first_order} days since first order")
    elif final_stage == "customer_active":
        reason_parts.append(f"Active customer, {days_since_first_order} days since first order")
    elif final_stage == "opportunity":
        reason_parts.append(f"Open opportunity in Negotiation (${lead.open_opp_amount:,.0f})")
    elif final_stage == "sql":
        if has_open_opp:
            reason_parts.append(f"Open opportunity in {open_opp_stage}")
        else:
            reason_parts.append(f"Lead score {lead_score} ≥ {thresholds['sql_min_score']}, recent activity")
    elif final_stage == "winback":
        reason_parts.append(f"Former customer, contract lapsed {(today - latest_contract_end).days} days ago")
    elif final_stage == "mql":
        reason_parts.append(f"Lead score {lead_score} ≥ {thresholds['mql_min_score']}")
    elif final_stage == "reactivation":
        reason_parts.append(f"Recent activity ({(today - latest_activity).days} days ago) after dormancy")
    elif final_stage == "subscriber":
        reason_parts.append("Valid email, no qualifying activity")
    elif final_stage == "dormant":
        days_inactive = (today - latest_activity).days if latest_activity else 999
        reason_parts.append(f"No activity for {days_inactive} days")
    elif final_stage == "lost":
        reason_parts.append(f"Lead status: {lead.lead_status}")

    reason = "; ".join(reason_parts) if reason_parts else "Default assignment"

    return Classification(
        lead_id=lead.lead_id,
        stage=final_stage,
        team=team_map.get(final_stage, "Unassigned"),
        priority=priority_map.get(final_stage, "P5"),
        reason=reason,
        rule_version=rule_version
    )


def classify_all_leads(leads: List[Lead], config: Dict) -> List[Classification]:
    """Classify all leads."""
    rule_version = get_rule_version(config)
    classifications = []

    for lead in leads:
        classifications.append(classify_lead(lead, config, rule_version))

    # Log distribution
    from collections import Counter
    stage_counts = Counter(c.stage for c in classifications)
    team_counts = Counter(c.team for c in classifications)
    priority_counts = Counter(c.priority for c in classifications)

    log.info(f"Stage distribution: {dict(stage_counts)}")
    log.info(f"Team distribution: {dict(team_counts)}")
    log.info(f"Priority distribution: {dict(priority_counts)}")

    return classifications


# ─── Load: Warehouse ──────────────────────────────────────────────────────

def init_warehouse(conn: duckdb.DuckDBPyConnection) -> None:
    """Create warehouse tables if not exist."""
    conn.execute("""
        CREATE TABLE IF NOT EXISTS leads (
            lead_id VARCHAR PRIMARY KEY,
            first_name VARCHAR,
            last_name VARCHAR,
            email VARCHAR,
            phone VARCHAR,
            company VARCHAR,
            company_size INTEGER,
            industry VARCHAR,
            country VARCHAR,
            source VARCHAR,
            lead_status VARCHAR,
            created_date DATE,
            owner VARCHAR,
            norm_email VARCHAR,
            dedup_key VARCHAR,
            is_customer BOOLEAN,
            first_order_date DATE,
            latest_contract_end DATE,
            total_orders INTEGER,
            total_revenue DOUBLE,
            lead_score INTEGER,
            latest_activity_date DATE,
            has_open_opportunity BOOLEAN,
            open_opp_stage VARCHAR,
            open_opp_amount DOUBLE,
            has_high_severity_ticket BOOLEAN,
            open_ticket_count INTEGER,
            processed_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
        )
    """)

    conn.execute("""
        CREATE TABLE IF NOT EXISTS classifications (
            lead_id VARCHAR PRIMARY KEY,
            stage VARCHAR,
            team VARCHAR,
            priority VARCHAR,
            reason VARCHAR,
            rule_version VARCHAR,
            classified_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
            FOREIGN KEY (lead_id) REFERENCES leads(lead_id)
        )
    """)

    conn.execute("""
        CREATE TABLE IF NOT EXISTS activities (
            activity_id VARCHAR PRIMARY KEY,
            lead_id VARCHAR,
            activity_type VARCHAR,
            activity_date DATE,
            FOREIGN KEY (lead_id) REFERENCES leads(lead_id)
        )
    """)

    conn.execute("""
        CREATE TABLE IF NOT EXISTS opportunities (
            opp_id VARCHAR PRIMARY KEY,
            lead_id VARCHAR,
            stage VARCHAR,
            amount DOUBLE,
            close_date DATE,
            FOREIGN KEY (lead_id) REFERENCES leads(lead_id)
        )
    """)

    conn.execute("""
        CREATE TABLE IF NOT EXISTS orders (
            order_id VARCHAR PRIMARY KEY,
            lead_id VARCHAR,
            order_date DATE,
            amount DOUBLE,
            contract_end_date DATE,
            FOREIGN KEY (lead_id) REFERENCES leads(lead_id)
        )
    """)

    conn.execute("""
        CREATE TABLE IF NOT EXISTS tickets (
            ticket_id VARCHAR PRIMARY KEY,
            lead_id VARCHAR,
            opened_date DATE,
            status VARCHAR,
            severity VARCHAR,
            FOREIGN KEY (lead_id) REFERENCES leads(lead_id)
        )
    """)

    conn.execute("""
        CREATE TABLE IF NOT EXISTS quarantine (
            id INTEGER PRIMARY KEY,
            source_file VARCHAR,
            row_number INTEGER,
            original_data JSON,
            reject_reason VARCHAR,
            quarantined_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
        )
    """)

    conn.execute("""
        CREATE TABLE IF NOT EXISTS pipeline_runs (
            run_id VARCHAR PRIMARY KEY,
            started_at TIMESTAMP,
            completed_at TIMESTAMP,
            rule_version VARCHAR,
            leads_input INTEGER,
            leads_clean INTEGER,
            leads_quarantined INTEGER,
            classifications_created INTEGER,
            status VARCHAR
        )
    """)


def load_to_warehouse(
    conn: duckdb.DuckDBPyConnection,
    leads: List[Lead],
    classifications: List[Classification],
    activities: List[Dict],
    opportunities: List[Dict],
    orders: List[Dict],
    tickets: List[Dict],
    quarantine: List[QuarantineRecord],
    run_id: str,
    rule_version: str
) -> None:
    """Load all data to warehouse (idempotent via PK)."""

    # Leads - explicit columns to avoid parameter count mismatch
    for lead in leads:
        conn.execute("""
            INSERT OR REPLACE INTO leads (
                lead_id, first_name, last_name, email, phone, company, company_size,
                industry, country, source, lead_status, created_date, owner,
                norm_email, dedup_key, is_customer, first_order_date, latest_contract_end,
                total_orders, total_revenue, lead_score, latest_activity_date,
                has_open_opportunity, open_opp_stage, open_opp_amount,
                has_high_severity_ticket, open_ticket_count
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
        """, [
            lead.lead_id, lead.first_name, lead.last_name, lead.email, lead.phone,
            lead.company, lead.company_size, lead.industry, lead.country, lead.source,
            lead.lead_status, lead.created_date, lead.owner, lead.norm_email, lead.dedup_key,
            lead.is_customer, lead.first_order_date, lead.latest_contract_end,
            lead.total_orders, lead.total_revenue, lead.lead_score, lead.latest_activity_date,
            lead.has_open_opportunity, lead.open_opp_stage, lead.open_opp_amount,
            lead.has_high_severity_ticket, lead.open_ticket_count
        ])

    # Classifications
    for c in classifications:
        conn.execute("""
            INSERT OR REPLACE INTO classifications VALUES (?, ?, ?, ?, ?, ?, CURRENT_TIMESTAMP)
        """, [c.lead_id, c.stage, c.team, c.priority, c.reason, c.rule_version])

    # Build set of valid lead_ids for FK filtering
    valid_lead_ids = {l.lead_id for l in leads}

    # Activities (filter to valid leads)
    for a in activities:
        if a["lead_id"] in valid_lead_ids:
            conn.execute("""
                INSERT OR REPLACE INTO activities VALUES (?, ?, ?, ?)
            """, [a["activity_id"], a["lead_id"], a["activity_type"], a["activity_date"]])

    # Opportunities
    for o in opportunities:
        if o["lead_id"] in valid_lead_ids:
            conn.execute("""
                INSERT OR REPLACE INTO opportunities VALUES (?, ?, ?, ?, ?)
            """, [o["opp_id"], o["lead_id"], o["stage"], o["amount"], o["close_date"]])

    # Orders
    for o in orders:
        if o["lead_id"] in valid_lead_ids:
            conn.execute("""
                INSERT OR REPLACE INTO orders VALUES (?, ?, ?, ?, ?)
            """, [o["order_id"], o["lead_id"], o["order_date"], o["amount"], o["contract_end_date"]])

    # Tickets
    for t in tickets:
        if t["lead_id"] in valid_lead_ids:
            conn.execute("""
                INSERT OR REPLACE INTO tickets VALUES (?, ?, ?, ?, ?)
            """, [t["ticket_id"], t["lead_id"], t["opened_date"], t["status"], t["severity"]])

    # Quarantine
    for i, q in enumerate(quarantine):
        conn.execute("""
            INSERT OR REPLACE INTO quarantine VALUES (?, ?, ?, ?, ?, CURRENT_TIMESTAMP)
        """, [i, q.source_file, q.row_number, json.dumps(q.original_data), q.reject_reason])

    # Pipeline run log
    conn.execute("""
        INSERT OR REPLACE INTO pipeline_runs VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
    """, [
        run_id,
        datetime.now(),
        datetime.now(),
        rule_version,
        len(leads) + sum(1 for q in quarantine if q.source_file.startswith("leads")),
        len(leads),
        len(quarantine),
        len(classifications),
        "completed"
    ])

    log.info(f"Loaded to warehouse: {len(leads)} leads, {len(classifications)} classifications, {len(quarantine)} quarantined")


# ─── Load: Team Queue Files ───────────────────────────────────────────────

def write_team_queues(classifications: List[Classification], leads: List[Lead]) -> None:
    """Write one CSV per team with their work queue."""
    lead_map = {l.lead_id: l for l in leads}

    # Group by team
    from collections import defaultdict
    team_queues = defaultdict(list)
    for c in classifications:
        lead = lead_map.get(c.lead_id)
        if lead:
            team_queues[c.team].append({
                "lead_id": c.lead_id,
                "name": f"{lead.first_name} {lead.last_name}",
                "email": lead.email,
                "company": lead.company,
                "country": lead.country,
                "source": lead.source,
                "stage": c.stage,
                "priority": c.priority,
                "reason": c.reason,
                "lead_score": lead.lead_score,
                "is_customer": lead.is_customer,
                "total_revenue": lead.total_revenue,
                "latest_contract_end": lead.latest_contract_end,
                "open_opp_stage": lead.open_opp_stage,
                "open_opp_amount": lead.open_opp_amount,
                "has_high_severity_ticket": lead.has_high_severity_ticket,
                "rule_version": c.rule_version,
            })

    # Write each team's queue
    for team, rows in team_queues.items():
        # Sort by priority (P0 first), then lead_score desc
        priority_order = {"P0": 0, "P1": 1, "P2": 2, "P3": 3, "P4": 4, "P5": 5}
        rows.sort(key=lambda r: (priority_order.get(r["priority"], 9), -r["lead_score"]))

        safe_team = team.replace(" ", "_").replace("(", "").replace(")", "").replace("/", "_")
        path = OUTPUT_DIR / f"queue_{safe_team}.csv"

        fieldnames = rows[0].keys() if rows else [
            "lead_id", "name", "email", "company", "country", "source", "stage",
            "priority", "reason", "lead_score", "is_customer", "total_revenue",
            "latest_contract_end", "open_opp_stage", "open_opp_amount",
            "has_high_severity_ticket", "rule_version"
        ]

        with open(path, "w", newline="", encoding="utf-8") as f:
            writer = csv.DictWriter(f, fieldnames=fieldnames)
            writer.writeheader()
            writer.writerows(rows)

        log.info(f"Wrote {len(rows)} leads to {path.name}")

    # Write rejects file
    quarantine_path = OUTPUT_DIR / "rejects.csv"
    # We'll write this from the main function after collecting all quarantine


# ─── Main Pipeline ────────────────────────────────────────────────────────

def run_pipeline(reference_date: date = REFERENCE_DATE) -> Dict:
    """Run the complete ETL pipeline."""
    global REFERENCE_DATE
    REFERENCE_DATE = reference_date

    run_id = f"run_{datetime.now().strftime('%Y%m%d_%H%M%S')}"
    log.info(f"=== Starting pipeline {run_id} (reference_date={REFERENCE_DATE}) ===")

    config = load_config()
    rule_version = get_rule_version(config)
    all_quarantine = []

    # --- Extract ---
    log.info("--- Extract ---")
    leads, q = extract_leads()
    all_quarantine.extend(q)

    activities, q = extract_activities()
    all_quarantine.extend(q)

    opportunities, q = extract_opportunities()
    all_quarantine.extend(q)

    orders, q = extract_orders()
    all_quarantine.extend(q)

    tickets, q = extract_tickets()
    all_quarantine.extend(q)

    # --- Transform: Deduplicate ---
    log.info("--- Transform: Deduplicate ---")
    leads, all_quarantine = deduplicate_leads(leads, all_quarantine)

    # --- Transform: Enrich ---
    log.info("--- Transform: Enrich ---")
    leads = enrich_leads(leads, activities, opportunities, orders, tickets, config)

    # --- Classify & Route ---
    log.info("--- Classify & Route ---")
    classifications = classify_all_leads(leads, config)

    # --- Load: Warehouse ---
    log.info("--- Load: Warehouse ---")
    conn = duckdb.connect(str(WAREHOUSE_PATH))
    init_warehouse(conn)
    load_to_warehouse(
        conn, leads, classifications, activities, opportunities, orders, tickets,
        all_quarantine, run_id, rule_version
    )
    conn.close()

    # --- Load: Team Queues ---
    log.info("--- Load: Team Queues ---")
    write_team_queues(classifications, leads)

    # Write rejects
    rejects_path = OUTPUT_DIR / "rejects.csv"
    with open(rejects_path, "w", newline="", encoding="utf-8") as f:
        writer = csv.DictWriter(f, fieldnames=["source_file", "row_number", "original_data", "reject_reason"])
        writer.writeheader()
        for q in all_quarantine:
            writer.writerow({
                "source_file": q.source_file,
                "row_number": q.row_number,
                "original_data": json.dumps(q.original_data),
                "reject_reason": q.reject_reason
            })
    log.info(f"Wrote {len(all_quarantine)} rejected records to {rejects_path.name}")

    # --- Summary ---
    summary = {
        "run_id": run_id,
        "reference_date": str(REFERENCE_DATE),
        "rule_version": rule_version,
        "leads_input": len(leads) + sum(1 for q in all_quarantine if q.source_file == "leads.csv"),
        "leads_clean": len(leads),
        "leads_quarantined": len(all_quarantine),
        "classifications": len(classifications),
        "teams": len(set(c.team for c in classifications)),
        "status": "completed"
    }

    log.info(f"=== Pipeline {run_id} completed ===")
    log.info(f"Summary: {summary}")

    return summary


if __name__ == "__main__":
    run_pipeline()