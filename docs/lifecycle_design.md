# Lifecycle Design Document

## 1. Lifecycle Stages & Entry Conditions

| Stage | Entry Condition (based on available data) |
|-------|-------------------------------------------|
| **Subscriber** | Lead exists in `leads.csv` with valid email; no activity, opportunity, order, or ticket |
| **MQL** (Marketing Qualified Lead) | Has ≥1 marketing activity (`web_visit`, `email_open`, `form_submit`, `demo_request`) AND lead score ≥ 30 |
| **SQL** (Sales Qualified Lead) | Has ≥1 sales activity (`call`, `meeting`) OR open opportunity in `Qualification`/`Proposal` stage AND lead score ≥ 60 |
| **Opportunity** | Has open opportunity in `Negotiation` stage |
| **Customer - Onboarding** | Has ≥1 order (Closed Won) AND contract_end_date > today (2026-11-16) AND no prior onboarding completion marker |
| **Customer - Active** | Has ≥1 order AND contract_end_date > today AND onboarding considered complete (heuristic: >30 days since first order) |
| **Customer - At Risk** | Active customer WITH high-severity open ticket (Escalated/High) OR contract ends within 30 days |
| **Customer - Renewal Window** | Active customer AND contract_end_date between today and today+90 days |
| **Dormant** | No activity in last 180 days, no open opportunity, no open ticket, not a customer |
| **Lost** | Lead status = 'Lost'/'Disqualified' OR opportunity = 'Closed Lost' with no subsequent activity/order |
| **Win-back** | Former customer (has order) AND contract_end_date < today (lapsed) AND no new order since |
| **Reactivation** | Dormant lead with new activity in last 30 days |

---

## 2. Team Ownership & Precedence

| Stage | Owning Team | Rationale |
|-------|-------------|-----------|
| Subscriber | Marketing Nurture | Top-of-funnel, needs nurturing |
| MQL | Marketing Nurture | Marketing-driven, not yet sales-ready |
| SQL | Inside Sales | Sales-ready, needs qualification call |
| Opportunity | Enterprise Sales | Active deal, high-touch |
| Customer - Onboarding | Customer Success (Onboarding) | New customer, needs implementation |
| Customer - Active | Account Management | Ongoing relationship management |
| Customer - At Risk | Customer Success (Onboarding) + Service | Needs intervention to prevent churn |
| Customer - Renewal Window | Renewals | Proactive renewal outreach |
| Dormant | Marketing Nurture | Re-engagement campaigns |
| Lost | Win-back | Learn why lost, maybe revive |
| Win-back | Win-back | Former customers, win-back campaigns |
| Reactivation | Inside Sales | Re-engaged, treat as warm lead |

### Precedence Rules (when a lead qualifies for multiple stages)

**Priority order (highest first):**
1. **Customer - Renewal Window** → Renewals (revenue at stake)
2. **Customer - At Risk** → Customer Success/Service (churn prevention)
3. **Customer - Onboarding** → Customer Success (onboarding commitment)
4. **Opportunity** → Enterprise Sales (active deal)
5. **SQL** → Inside Sales (qualified, needs action)
6. **Customer - Active** → Account Management (steady state)
7. **Win-back** → Win-back (former customer, known value)
8. **MQL** → Marketing Nurture (warm but not sales-ready)
9. **Reactivation** → Inside Sales (re-engaged)
10. **Subscriber** → Marketing Nurture (cold)
11. **Dormant** → Marketing Nurture (cold)
12. **Lost** → Win-back (lowest priority)

**Why this order:** Revenue-critical stages (renewal, at-risk, active deals) take precedence. Customer stages outrank prospect stages because existing revenue > potential revenue. Win-back outranks MQL because past customers have known fit.

---

## 3. Business Rules Assumed (Need Confirmation)

| # | Assumption | Question for Business |
|---|------------|----------------------|
| 1 | **Onboarding completion = 30 days after first order** | "What defines 'onboarding complete'? Is it a milestone, time-based, or CSM sign-off?" |
| 2 | **Lead score weights: call/meeting=15, demo_request=12, form_submit=8, web_visit=3, email_open=2** | "Do these activity weights reflect actual conversion influence? Should we weight by recency?" |
| 3 | **Contract renewal window = 90 days before contract_end_date** | "What is the standard renewal outreach window? 60, 90, 120 days?" |
| 4 | **Dormant threshold = 180 days no activity** | "What inactivity period defines 'dormant' for your sales cycle?" |
| 5 | **High-severity ticket = Escalated status OR High severity** | "Should 'Escalated' status always trigger At Risk, or only High severity?" |
| 6 | **Deduplication key = normalized email (lowercase, trimmed)** | "Is email the true person identifier? What about leads with no email—use phone+name fuzzy match?" |
| 7 | **Lead status 'Converted' = has order** | "Does 'Converted' in lead_status always mean an order exists? Can a lead be Converted without an order?" |