-- 1. How many leads sit in each lifecycle stage?

SELECT
    c.stage AS lifecycle_stage,
    COUNT(*) AS lead_count,
    ROUND(100.0 * COUNT(*) / SUM(COUNT(*)) OVER (), 1) AS pct_of_total
FROM classifications c
JOIN leads l ON l.lead_id = c.lead_id
GROUP BY c.stage
ORDER BY lead_count DESC;


-- 2. What is the workload (lead count) per team and priority?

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


-- 3. How much customer lifetime value is in the renewal window?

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


-- 4. Which lead source produces the best share of SQL-or-better leads?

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

-- 5. Which customers have a high-severity open ticket, ranked by value?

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