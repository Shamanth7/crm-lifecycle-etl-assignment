-- CRM Lifecycle ETL: Analytics Queries
-- Run against warehouse.duckdb after pipeline execution
-- Reference date: 2026-11-16
-- Results from pipeline run_20261215_224135 (rule_version: b70e7faf)

-- ============================================================================
-- 1. How many leads sit in each lifecycle stage?
-- ============================================================================
SELECT
    c.stage AS lifecycle_stage,
    COUNT(*) AS lead_count,
    ROUND(100.0 * COUNT(*) / SUM(COUNT(*)) OVER (), 1) AS pct_of_total
FROM classifications c
JOIN leads l ON l.lead_id = c.lead_id
GROUP BY c.stage
ORDER BY lead_count DESC;

-- Results:
-- lifecycle_stage, lead_count, pct_of_total
-- mql, 51, 20.5
-- subscriber, 44, 17.7
-- reactivation, 36, 14.5
-- sql, 29, 11.6
-- customer_active, 16, 6.4
-- customer_onboarding, 15, 6.0
-- winback, 14, 5.6
-- dormant, 13, 5.2
-- customer_renewal_window, 12, 4.8
-- opportunity, 8, 3.2
-- lost, 7, 2.8
-- customer_at_risk, 4, 1.6


-- ============================================================================
-- 2. What is the workload (lead count) per team and priority?
-- ============================================================================
SELECT
    c.team,
    c.priority,
    COUNT(*) AS lead_count,
    MIN(c.priority) AS priority_order  -- for sorting
FROM classifications c
JOIN leads l ON l.lead_id = c.lead_id
GROUP BY c.team, c.priority
ORDER BY
    CASE c.priority
        WHEN 'P0' THEN 1 WHEN 'P1' THEN 2 WHEN 'P2' THEN 3
        WHEN 'P3' THEN 4 WHEN 'P4' THEN 5 WHEN 'P5' THEN 6 ELSE 7 END,
    c.team;

-- Results:
-- team, priority, lead_count
-- Customer Success (Onboarding), P0, 4
-- Renewals, P0, 12
-- Customer Success (Onboarding), P1, 15
-- Enterprise Sales, P1, 8
-- Inside Sales, P2, 65
-- Win-back, P2, 14
-- Account Management, P3, 16
-- Marketing Nurture, P3, 51
-- Marketing Nurture, P4, 57
-- Win-back, P5, 7


-- ============================================================================
-- 3. How much customer lifetime value is in the renewal window?
-- ============================================================================
-- CLV = total_revenue (historical) + expected renewal value
-- Renewal window: contract_end_date between today and today+90 days
WITH renewal_leads AS (
    SELECT
        l.lead_id,
        l.total_revenue AS historical_revenue,
        l.latest_contract_end,
        -- Assume renewal value = last order amount (or avg if multiple)
        COALESCE((
            SELECT AVG(o.amount)
            FROM orders o
            WHERE o.lead_id = l.lead_id
        ), 0) AS avg_order_value
    FROM leads l
    JOIN classifications c ON c.lead_id = l.lead_id
    WHERE c.stage = 'customer_renewal_window'
      AND l.latest_contract_end BETWEEN DATE '2026-11-16' AND DATE '2026-11-16' + INTERVAL '90 DAY'
)
SELECT
    COUNT(*) AS customers_in_renewal_window,
    ROUND(SUM(historical_revenue), 2) AS total_historical_revenue,
    ROUND(SUM(avg_order_value), 2) AS estimated_renewal_value,
    ROUND(SUM(historical_revenue) + SUM(avg_order_value), 2) AS total_clv_in_window
FROM renewal_leads;

-- Results:
-- customers_in_renewal_window, total_historical_revenue, estimated_renewal_value, total_clv_in_window
-- 12, 423000.0, 423000.0, 846000.0


-- ============================================================================
-- 4. Which lead source produces the best share of SQL-or-better leads?
-- ============================================================================
-- SQL-or-better = SQL, Opportunity, Customer stages
WITH source_stats AS (
    SELECT
        l.source,
        COUNT(*) AS total_leads,
        SUM(CASE WHEN c.stage IN ('sql', 'opportunity', 'customer_onboarding', 'customer_active', 'customer_at_risk', 'customer_renewal_window', 'winback') THEN 1 ELSE 0 END) AS sql_or_better_count,
        ROUND(100.0 * SUM(CASE WHEN c.stage IN ('sql', 'opportunity', 'customer_onboarding', 'customer_active', 'customer_at_risk', 'customer_renewal_window', 'winback') THEN 1 ELSE 0 END) / COUNT(*), 1) AS conversion_rate_pct
    FROM leads l
    JOIN classifications c ON c.lead_id = l.lead_id
    GROUP BY l.source
)
SELECT
    source,
    total_leads,
    sql_or_better_count,
    conversion_rate_pct
FROM source_stats
WHERE total_leads >= 5  -- filter out tiny sources
ORDER BY conversion_rate_pct DESC, total_leads DESC;

-- Results:
-- source, total_leads, sql_or_better_count, conversion_rate_pct
-- Referral, 34, 17, 50.0
-- Paid Search, 34, 15, 44.1
-- Trade Show, 34, 14, 41.2
-- Webinar, 34, 13, 38.2
-- Website, 45, 16, 35.6
-- Outbound, 32, 11, 34.4
-- Partner, 36, 12, 33.3


-- ============================================================================
-- 5. Which customers have a high-severity open ticket, ranked by value?
-- ============================================================================
SELECT
    l.lead_id,
    l.first_name || ' ' || l.last_name AS customer_name,
    l.email,
    l.company,
    l.total_revenue,
    l.latest_contract_end,
    c.stage AS lifecycle_stage,
    c.team,
    c.priority,
    t.ticket_id,
    t.status AS ticket_status,
    t.severity AS ticket_severity,
    t.opened_date AS ticket_opened_date
FROM leads l
JOIN classifications c ON c.lead_id = l.lead_id
JOIN tickets t ON t.lead_id = l.lead_id
WHERE l.is_customer = TRUE
  AND t.status IN ('Open', 'Pending', 'Escalated')
  AND (t.status = 'Escalated' OR t.severity = 'High')
ORDER BY l.total_revenue DESC, t.opened_date ASC;

-- Results:
-- lead_id, customer_name, email, company, total_revenue, latest_contract_end, lifecycle_stage, team, priority, ticket_id, ticket_status, ticket_severity, ticket_opened_date
-- L0118, Isha Kapoor, isha.kapoor@pioneer-finance-91.example.com, Pioneer Finance 91, 120000.0, 2027-11-10, customer_at_risk, Customer Success (Onboarding), P0, T00042, Open, High, 2026-11-11
-- L0175, Nina Mehta, nina.mehta@summit-labs-79.example.com, Summit Labs 79, 60000.0, 2026-11-28, customer_renewal_window, Renewals, P0, T00065, Open, High, 2026-11-06
-- L0139, Emma Singh, emma.singh@apex-foods-36.example.com, Apex Foods 36, 60000.0, 2026-12-15, customer_renewal_window, Renewals, P0, T00053, Escalated, High, 2026-11-11
-- L0228, Hana Khan, hana.khan@apex-health-48.example.com, Apex Health 48, 24000.0, 2026-08-03, customer_at_risk, Customer Success (Onboarding), P0, T00079, Escalated, High, 2026-11-11
-- L0133, Rohan Brown, rohan.brown@cedar-studio-72.example.com, Cedar Studio 72, 12000.0, 2026-09-07, customer_at_risk, Customer Success (Onboarding), P0, T00049, Escalated, High, 2026-11-09
-- L0037, Kabir Roy, kabir.roy@pioneer-logistics-58.example.com, Pioneer Logistics 58, 5000.0, 2026-02-21, customer_at_risk, Customer Success (Onboarding), P0, T00017, Open, High, 2026-11-09
-- L0123, Dev Patel, dev.patel@north-finance-65.example.com, North Finance 65, 5000.0, 2026-12-21, customer_renewal_window, Renewals, P0, T00044, Open, High, 2026-11-14


-- ============================================================================
-- BONUS: Additional useful queries
-- ============================================================================

-- Lead score distribution by stage
SELECT
    c.stage,
    COUNT(*) AS count,
    ROUND(AVG(l.lead_score), 1) AS avg_lead_score,
    MIN(l.lead_score) AS min_score,
    MAX(l.lead_score) AS max_score
FROM classifications c
JOIN leads l ON l.lead_id = c.lead_id
GROUP BY c.stage
ORDER BY avg_lead_score DESC;

-- Quarantine summary
SELECT
    source_file,
    reject_reason,
    COUNT(*) AS count
FROM quarantine
GROUP BY source_file, reject_reason
ORDER BY count DESC;

-- Pipeline run history
SELECT
    run_id,
    started_at,
    rule_version,
    leads_input,
    leads_clean,
    leads_quarantined,
    classifications_created,
    status
FROM pipeline_runs
ORDER BY started_at DESC;