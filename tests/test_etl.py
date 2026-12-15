#!/usr/bin/env python3
"""
Tests for CRM Lifecycle ETL Pipeline
"""

import pytest
import json
from datetime import date, timedelta
from pathlib import Path
import sys

sys.path.insert(0, str(Path(__file__).parent.parent / "src"))

from etl import (
    parse_date,
    parse_currency,
    normalize_email,
    normalize_country,
    normalize_status,
    generate_dedup_key,
    load_config,
    get_rule_version,
    classify_lead,
    Lead,
    Classification,
    REFERENCE_DATE,
)

# ─── Test Data ────────────────────────────────────────────────────────────

@pytest.fixture
def config():
    return load_config()

@pytest.fixture
def rule_version(config):
    return get_rule_version(config)

@pytest.fixture
def sample_lead():
    return Lead(
        lead_id="L001",
        first_name="John",
        last_name="Doe",
        email="john.doe@example.com",
        phone="+1-555-1234",
        company="Acme Corp",
        company_size=100,
        industry="SaaS",
        country="USA",
        source="Website",
        lead_status="New",
        created_date=date(2026, 1, 15),
        owner="j.smith",
        norm_email="john.doe@example.com",
        dedup_key="email:john.doe@example.com",
    )

# ─── Utility Tests ────────────────────────────────────────────────────────

class TestParseDate:
    def test_iso_format(self):
        assert parse_date("2026-11-16") == date(2026, 11, 16)

    def test_dd_mm_yyyy(self):
        assert parse_date("16/11/2026") == date(2026, 11, 16)

    def test_dd_mon_yyyy(self):
        assert parse_date("16-Nov-2026") == date(2026, 11, 16)

    def test_invalid_returns_none(self):
        assert parse_date("not-a-date") is None
        assert parse_date("") is None
        assert parse_date(None) is None

class TestParseCurrency:
    def test_dollar_with_comma(self):
        assert parse_currency("$5,000") == 5000.0

    def test_plain_number(self):
        assert parse_currency("10000") == 10000.0

    def test_decimal(self):
        assert parse_currency("$1,234.56") == 1234.56

    def test_invalid_returns_none(self):
        assert parse_currency("abc") is None
        assert parse_currency("") is None

class TestNormalizeEmail:
    def test_lowercase_and_trim(self):
        assert normalize_email("  JOHN@EXAMPLE.COM  ") == "john@example.com"

    def test_empty(self):
        assert normalize_email("") == ""
        assert normalize_email(None) == ""

class TestNormalizeCountry:
    def test_us_variants(self):
        assert normalize_country("US") == "USA"
        assert normalize_country("USA") == "USA"
        assert normalize_country("United States") == "USA"

    def test_uk_variants(self):
        assert normalize_country("UK") == "GBR"
        assert normalize_country("United Kingdom") == "GBR"

    def test_unknown_defaults_to_first_3(self):
        assert normalize_country("France") == "FRA"
        assert normalize_country("Germany") == "DEU"

class TestNormalizeStatus:
    def test_title_case(self):
        assert normalize_status("new") == "New"
        assert normalize_status("CLOSED WON") == "Closed Won"
        assert normalize_status("  qualified  ") == "Qualified"

class TestDedupKey:
    def test_email_preferred(self):
        lead = Lead(
            lead_id="L1", first_name="John", last_name="Doe",
            email="john@example.com", phone="", company="Acme",
            company_size=None, industry="", country="USA", source="", lead_status="",
            created_date=None, owner="", norm_email="john@example.com", dedup_key=""
        )
        assert generate_dedup_key(lead) == "email:john@example.com"

    def test_fallback_to_name_company(self):
        lead = Lead(
            lead_id="L1", first_name="John", last_name="Doe",
            email="", phone="", company="Acme",
            company_size=None, industry="", country="USA", source="", lead_status="",
            created_date=None, owner="", norm_email="", dedup_key=""
        )
        key = generate_dedup_key(lead)
        assert key.startswith("nameco:")

# ─── Config Tests ─────────────────────────────────────────────────────────

class TestConfig:
    def test_config_loads(self, config):
        assert "lead_score_weights" in config
        assert "thresholds" in config
        assert "precedence_order" in config
        assert "team_mapping" in config
        assert "priority_mapping" in config

    def test_weights_present(self, config):
        weights = config["lead_score_weights"]
        assert weights["call"] == 15
        assert weights["meeting"] == 15
        assert weights["demo_request"] == 12
        assert weights["form_submit"] == 8
        assert weights["web_visit"] == 3
        assert weights["email_open"] == 2

    def test_thresholds_present(self, config):
        t = config["thresholds"]
        assert t["mql_min_score"] == 30
        assert t["sql_min_score"] == 60
        assert t["dormant_days"] == 180
        assert t["renewal_window_days"] == 90

# ─── Classification Tests ─────────────────────────────────────────────────

class TestClassification:
    """Test routing rules and precedence."""

    def test_customer_renewal_window_precedence(self, sample_lead, config, rule_version):
        """Renewal window should win over other customer stages."""
        lead = sample_lead
        lead.is_customer = True
        lead.latest_contract_end = REFERENCE_DATE + timedelta(days=30)  # In renewal window
        lead.first_order_date = REFERENCE_DATE - timedelta(days=100)
        lead.total_revenue = 50000
        lead.has_high_severity_ticket = True  # Also qualifies for at_risk

        result = classify_lead(lead, config, rule_version)

        assert result.stage == "customer_renewal_window"
        assert result.team == "Renewals"
        assert result.priority == "P0"

    def test_customer_at_risk_high_ticket(self, sample_lead, config, rule_version):
        """High-severity ticket triggers at_risk."""
        lead = sample_lead
        lead.is_customer = True
        lead.latest_contract_end = REFERENCE_DATE + timedelta(days=200)  # Not in renewal window
        lead.first_order_date = REFERENCE_DATE - timedelta(days=100)
        lead.has_high_severity_ticket = True

        result = classify_lead(lead, config, rule_version)

        assert result.stage == "customer_at_risk"
        assert result.team == "Customer Success (Onboarding)"
        assert result.priority == "P0"

    def test_customer_at_risk_contract_ending(self, sample_lead, config, rule_version):
        """Contract ending soon triggers at_risk (but renewal window takes precedence)."""
        lead = sample_lead
        lead.is_customer = True
        lead.latest_contract_end = REFERENCE_DATE + timedelta(days=15)  # Within 30 days AND renewal window
        lead.first_order_date = REFERENCE_DATE - timedelta(days=100)
        lead.has_high_severity_ticket = False

        result = classify_lead(lead, config, rule_version)

        # Renewal window (≤90 days) takes precedence over at-risk (≤30 days)
        assert result.stage == "customer_renewal_window"
        assert result.team == "Renewals"
        assert result.priority == "P0"

    def test_customer_onboarding(self, sample_lead, config, rule_version):
        """New customer (<30 days since first order) goes to onboarding."""
        lead = sample_lead
        lead.is_customer = True
        lead.latest_contract_end = REFERENCE_DATE + timedelta(days=365)
        lead.first_order_date = REFERENCE_DATE - timedelta(days=15)
        lead.has_high_severity_ticket = False

        result = classify_lead(lead, config, rule_version)

        assert result.stage == "customer_onboarding"
        assert result.team == "Customer Success (Onboarding)"
        assert result.priority == "P1"

    def test_customer_active(self, sample_lead, config, rule_version):
        """Established customer goes to active."""
        lead = sample_lead
        lead.is_customer = True
        lead.latest_contract_end = REFERENCE_DATE + timedelta(days=365)
        lead.first_order_date = REFERENCE_DATE - timedelta(days=100)
        lead.has_high_severity_ticket = False

        result = classify_lead(lead, config, rule_version)

        assert result.stage == "customer_active"
        assert result.team == "Account Management"
        assert result.priority == "P3"

    def test_opportunity_negotiation(self, sample_lead, config, rule_version):
        """Open opportunity in Negotiation stage."""
        lead = sample_lead
        lead.has_open_opportunity = True
        lead.open_opp_stage = "Negotiation"
        lead.open_opp_amount = 50000

        result = classify_lead(lead, config, rule_version)

        assert result.stage == "opportunity"
        assert result.team == "Enterprise Sales"
        assert result.priority == "P1"

    def test_sql_via_opportunity(self, sample_lead, config, rule_version):
        """Open opportunity in Qualification/Proposal → SQL."""
        lead = sample_lead
        lead.has_open_opportunity = True
        lead.open_opp_stage = "Proposal"

        result = classify_lead(lead, config, rule_version)

        assert result.stage == "sql"
        assert result.team == "Inside Sales"
        assert result.priority == "P2"

    def test_sql_via_lead_score(self, sample_lead, config, rule_version):
        """High lead score with recent activity → SQL."""
        lead = sample_lead
        lead.lead_score = 75
        lead.latest_activity_date = REFERENCE_DATE - timedelta(days=5)

        result = classify_lead(lead, config, rule_version)

        assert result.stage == "sql"

    def test_winback_lapsed_customer(self, sample_lead, config, rule_version):
        """Former customer with lapsed contract → Win-back."""
        lead = sample_lead
        lead.is_customer = True
        lead.latest_contract_end = REFERENCE_DATE - timedelta(days=60)
        lead.first_order_date = REFERENCE_DATE - timedelta(days=400)

        result = classify_lead(lead, config, rule_version)

        assert result.stage == "winback"
        assert result.team == "Win-back"
        assert result.priority == "P2"

    def test_mql_threshold(self, sample_lead, config, rule_version):
        """Lead score ≥ MQL threshold → MQL."""
        lead = sample_lead
        lead.lead_score = 35

        result = classify_lead(lead, config, rule_version)

        assert result.stage == "mql"
        assert result.team == "Marketing Nurture"
        assert result.priority == "P3"

    def test_reactivation_recent_activity(self, sample_lead, config, rule_version):
        """Dormant lead with recent activity → Reactivation."""
        lead = sample_lead
        lead.lead_score = 20  # Below MQL
        lead.latest_activity_date = REFERENCE_DATE - timedelta(days=10)

        result = classify_lead(lead, config, rule_version)

        assert result.stage == "reactivation"
        assert result.team == "Inside Sales"
        assert result.priority == "P2"

    def test_subscriber_default(self, sample_lead, config, rule_version):
        """Valid email, no other qualification → Subscriber."""
        lead = sample_lead
        lead.lead_score = 5
        lead.latest_activity_date = None

        result = classify_lead(lead, config, rule_version)

        assert result.stage == "subscriber"
        assert result.team == "Marketing Nurture"
        assert result.priority == "P4"

    def test_dormant_long_inactive(self, sample_lead, config, rule_version):
        """No activity for >180 days → Dormant."""
        lead = sample_lead
        lead.lead_score = 10
        lead.latest_activity_date = REFERENCE_DATE - timedelta(days=200)

        result = classify_lead(lead, config, rule_version)

        assert result.stage == "dormant"
        assert result.team == "Marketing Nurture"
        assert result.priority == "P4"

    def test_lost_status(self, sample_lead, config, rule_version):
        """Lead status Lost → Lost stage."""
        lead = sample_lead
        lead.lead_status = "Lost"

        result = classify_lead(lead, config, rule_version)

        assert result.stage == "lost"
        assert result.team == "Win-back"
        assert result.priority == "P5"

# ─── Integration Test ─────────────────────────────────────────────────────

class TestPipelineIntegration:
    """Run pipeline and verify outputs exist."""

    def test_pipeline_runs(self, tmp_path):
        """Test that pipeline runs without error (smoke test)."""
        # This test requires the full pipeline - run separately
        pass


if __name__ == "__main__":
    pytest.main([__file__, "-v"])