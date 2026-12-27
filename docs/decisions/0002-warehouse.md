# ADR 0002: Warehouse

- **Status:** Accepted (2026-11-30)
- **Decision:** Databricks Free Edition, using its pre-created serverless SQL warehouse. dbt Core connects with `dbt-databricks`.

## Requirements

$0 with no credit card, still running in 6 months, works with dbt, and connects to Power BI Desktop for Project 2.

## Options (limits checked 2026-11-30)

| | Databricks Free Edition | MotherDuck Free (Lite) | Supabase Free |
|---|---|---|---|
| Cost | $0, no card | $0, no card | $0, no card |
| Limits | Fair-use compute quota (over it, compute pauses for the day; data is kept). One 2X-Small SQL warehouse. Serverless only. | 10 GB storage, 10 compute-hours/month | 500 MB database; project pauses after a week of low activity |
| Risks | No SLA. Non-commercial use only. Inactive accounts may be deleted. Outbound internet from Databricks is restricted. | Pricing changed twice in about a year | 500 MB fills fast with daily snapshots |
| Power BI | Built-in connector | Extra connector install | Built-in connector |

## Why Databricks

- It's a platform hiring teams screen for (lakehouse, Delta, Unity Catalog), and the same workspace prepares for the Databricks Fundamentals credential.
- Power BI on Databricks SQL is a common enterprise pairing, so Project 2 mirrors real stacks.
- Data survives a quota hit; only compute pauses.

## Consequences

- Ingestion runs in GitHub Actions, not inside Databricks, which sidesteps the outbound-internet restriction.
- Auth starts with a personal access token stored as a GitHub Actions secret. Moving to OAuth machine-to-machine is a "next step".
- No B-tree indexes, so the query-tuning write-up uses Databricks levers: query rewrites, clustering and file pruning, measured from the query profile.
- ~~The daily job keeps the account active.~~ It doesn't: only a person signing in counts, and the workspace is paused about four days after the last time ([ADR 0010](0010-when-databricks-sleeps.md)).
- Fallback: MotherDuck. Most staging SQL would need small dialect edits (JSON functions).
