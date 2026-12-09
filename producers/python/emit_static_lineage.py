#!/usr/bin/env python3
"""Example: declare lineage that no tool reports, with JobEvents and DatasetEvents.

Use these event types for things that cannot report lineage when they run:

  * DatasetEvent: metadata about a dataset with no job attached. Here: the landing files' owner
    and description.
  * JobEvent: what a job reads and writes, without a run. Here:
      - a Redshift stored procedure that is not instrumented, and
      - a BI dashboard, so impact analysis reaches the reports people actually use.

Run it from CI whenever the declarations change. The sink merges it into the same graph as the
runtime events, keyed by the same namespace + name.

    OPENLINEAGE__TRANSPORT__TYPE=console python emit_static_lineage.py   # print instead of sending
"""
from __future__ import annotations

import os

from lineage import (
    column_lineage_facet,
    documentation_facet,
    emit_dataset_event,
    emit_job_event,
    job_facets,
    ownership_facet,
    redshift,
    s3,
    schema_facet,
)

BUCKET = os.environ.get("LANDING_BUCKET", "bank-landing-zone")
customers_csv = s3(BUCKET, "core_banking/customers.csv")
accounts_csv = s3(BUCKET, "core_banking/accounts.csv")
customer_360 = redshift("marts", "mart_customer_360")
card_daily = redshift("raw", "card_txn_daily")
watchlist = redshift("marts", "risk_watchlist")
dashboard = ("superset://bank-superset", "dashboards/customer_360")

# 1. DatasetEvents: ownership and documentation of the landing files ----------------------------
for ds, what in [(customers_csv, "customer"), (accounts_csv, "account")]:
    emit_dataset_event(ds, {
        "documentation": documentation_facet(f"Daily {what} extract delivered by the core banking system at 01:00."),
        "ownership": ownership_facet("team:core-banking"),
    })

# 2. JobEvent: a stored procedure that cannot emit runtime events -------------------------------
WATCHLIST_SQL = """
INSERT INTO marts.risk_watchlist (customer_id, total_balance, card_spend_30d, reason)
SELECT c.customer_id, c.total_balance, sum(d.total_amount), 'HIGH_SPEND_LOW_BALANCE'
FROM marts.mart_customer_360 c
JOIN raw.card_txn_daily d ON d.customer_id = c.customer_id
WHERE d.txn_date >= current_date - 30
GROUP BY c.customer_id, c.total_balance
HAVING sum(d.total_amount) > 3 * c.total_balance
""".strip()

emit_job_event(
    "dw.sp_refresh_risk_watchlist",
    inputs=[customer_360, card_daily],
    outputs=[watchlist],
    facets=job_facets(integration="REDSHIFT", job_type="STORED_PROCEDURE", sql=WATCHLIST_SQL,
                      description="Stored procedure (not instrumented): risk watchlist.",
                      owners=["team:credit-risk"]),
    output_facets={watchlist: {
        "schema": schema_facet([("customer_id", "bigint"), ("total_balance", "numeric(18,2)"),
                                ("card_spend_30d", "numeric(18,2)"), ("reason", "varchar")]),
        "columnLineage": column_lineage_facet(
            {
                "customer_id": [(*customer_360, "customer_id", "DIRECT", "IDENTITY")],
                "total_balance": [(*customer_360, "total_balance", "DIRECT", "IDENTITY")],
                "card_spend_30d": [(*card_daily, "total_amount", "DIRECT", "AGGREGATION")],
            },
            dataset_level=[(*customer_360, "customer_id", "JOIN"), (*card_daily, "customer_id", "JOIN"),
                           (*card_daily, "txn_date", "FILTER"), (*card_daily, "total_amount", "FILTER")],
        ),
    }},
)

# 3. JobEvent: a BI dashboard as a downstream consumer -------------------------------------------
emit_job_event(
    "superset.customer_360_dashboard",
    job_namespace="bank-bi",
    inputs=[customer_360],
    outputs=[dashboard],
    facets=job_facets(integration="SUPERSET", job_type="DASHBOARD",
                      description="Customer 360 dashboard used by relationship managers.",
                      owners=["team:retail-analytics"]),
)
print("static lineage emitted: 2 DatasetEvents, 2 JobEvents")
