# OpenCleanroom and Databricks Clean Rooms

Checked against the public Databricks documentation on 31 December 2026. Product facts change: verify them against the linked pages before you rely on this comparison.

## Summary

The two products answer different questions, so a head-to-head comparison is the wrong frame.

- **Databricks Clean Rooms** controls *which code runs*. Collaborators share tables through Delta Sharing into an isolated environment and approve notebooks; an approved notebook can compute anything, and what its output reveals is the notebook author's responsibility.
- **OpenCleanroom** controls *what an answer reveals*. A consumer sends any query in a small SQL grammar; the rewriter bounds its sensitivity, the executor adds calibrated noise, and a ledger caps the total privacy loss (ε) per dataset.

OpenCleanroom does not compete with Databricks Clean Rooms as a multi-party collaboration platform. It covers one thing Databricks leaves to the notebook author: a formal, accounted bound on what leaves the room. On that axis it is ahead; on every platform axis it is behind.

## Comparison

| Dimension | Databricks Clean Rooms | OpenCleanroom 0.1.0a1 |
|---|---|---|
| Privacy model | Code approval: each party reviews and approves notebooks before they run. No automatic output control. | Differential privacy on every answer: truncation, clamping, discrete Laplace noise (OpenDP), ε ledger with consumer caps and epochs. |
| What bounds a leak | The reviewer's reading of the notebook. | A sensitivity proof per query shape, checked by property tests and a red-team suite. |
| Ad hoc questions | No: only approved notebooks run. | Yes, inside the grammar: `COUNT`, `SUM`, `AVG`, `WHERE`, `GROUP BY` on public keysets, FK → PK joins. |
| Workloads | SQL and Python notebooks, ML, jobs. | Aggregate SQL only. No `MIN`/`MAX`, `DISTINCT`, subqueries, ML. |
| Parties | Several collaborators with equal privileges, each bringing data. | One data owner (the admin) and many consumers. No policy negotiated between owners. |
| Trust in the operator | The room runs on Databricks-managed compute that no collaborator controls. | The operator sees raw data and owns the catalog file (`SECURITY.md`, known limits). |
| Deployment | Managed service. Every collaborator needs a Databricks account. | Self-hosted, Apache-2.0: a Python process, a SQLite catalog, DuckDB or Spark Connect. |
| Scale | Serverless Spark over Delta tables. | DuckDB on one machine, or a Spark cluster through Spark Connect (benchmark in `docs/benchmarks/`). |
| Identity and governance | Unity Catalog, account identities, system-table audit. | Hashed API keys, policy in git, audit table and `reconcile` in the catalog. No SSO, no roles. |
| Interfaces | Workspace UI, notebooks, jobs, REST API. | CLI, HTTP API, MCP server, web workbench, Streamlit admin console. |
| Assurance | Vendor certifications and support. | No independent audit; one maintainer. |

## Where OpenCleanroom is ahead

- **Output privacy by construction.** A consumer cannot write a query that singles out a privacy unit: the grammar, the rewriter and the noise make it impossible, and the ledger makes repeated querying finite. In Databricks Clean Rooms the same guarantee must be written into each notebook and re-reviewed on every change.
- **A cost before the spend.** `/v1/explain` and the workbench show the rewritten SQL, the sensitivity and the expected error of a query from the SQL and the policy alone, at no ε.
- **Evidence for a regulator.** Each answer has a documented ε, a sensitivity and an audit row. That is concrete input to an anonymity assessment (GDPR recital 26, WP29 Opinion 05/2014 criteria: singling out, linkability, inference). It is evidence, not a conclusion.
- **No platform dependency.** Consumers need an HTTP client or an MCP-capable agent, not an account on the data owner's platform.
- **Small audit surface.** The library that carries the guarantee is about 1,300 lines with four dependencies.

## Where it is behind

1. **Multi-party collaboration.** There is no notion of two owners who each bring a table and each set a policy on the join. This is the defining feature of a clean room in the Databricks, AWS and Snowflake sense.
2. **Operator trust.** Nothing stops the operator from reading raw data. A neutral third party, or a confidential-computing enclave with attestation, would be needed for mutually distrustful owners.
3. **Expressiveness.** Aggregates over a fixed `k` with public keysets. No `COUNT(DISTINCT)`, no quantiles, no private partition selection (needs δ, decided in ADR 0011, not implemented), no zCDP composition, no model training.
4. **Enterprise controls.** No SSO, no role separation between admin and auditor, no key rotation policy, no high-availability story (single gateway on SQLite, ADR 0006).
5. **Assurance.** No external audit, no certification, no support contract.

## Positioning

The realistic position is not "open-source Databricks Clean Rooms" but one of these:

- **The DP layer that a clean room lacks.** A data owner who already shares through Databricks, Snowflake or a lakehouse puts OpenCleanroom in front of the tables that carry personal data, and consumers query it instead of running notebooks. The Spark Connect backend is the path to try first against a Databricks cluster; this is untested.
- **A clean room for one owner and many consumers**: a public body, a hospital, a mobility operator that publishes statistics on demand to researchers or partners and needs a budget and an audit trail, with no cloud platform in the contract.
- **A data tool for AI agents.** The MCP server gives an agent aggregate access to personal data with a hard cap on what it can learn. The managed clean rooms have no equivalent.

The closest feature-level competitors are the differential-privacy options of AWS Clean Rooms and Snowflake (aggregation and DP policies), and the open-source Tumult Analytics, PipelineDP and Qrlew: compare against those before claiming a position.

## What would close the gap, in order

1. `COUNT(DISTINCT privacy_id)` and private partition selection with δ (ADR 0011): removes the public-keyset requirement, the most visible usability limit.
2. zCDP or Rényi accounting: several times more queries for the same budget.
3. Two-owner policies: each owner declares its tables and caps; a query on the join is charged to both ledgers.
4. OIDC login for the workbench and the console; admin and auditor roles.
5. An independent review of the rewriter and of the sensitivity proof.
6. A tested recipe on a Databricks SQL warehouse or cluster.

## Sources

- [What is Databricks Clean Rooms?](https://docs.databricks.com/aws/en/clean-rooms/) (Databricks documentation): collaborators, notebook approval, equal privileges, Databricks account requirement.
- [Clean Rooms security](https://databrickslabs.github.io/partner-architecture/data-collaboration/clean-rooms/security) (Databricks Labs partner architecture guide, not product documentation): output controls are the notebook author's responsibility; no automatic k-anonymity, differential privacy or minimum thresholds.
- [Limitations of AWS Clean Rooms Differential Privacy](https://docs.aws.amazon.com/clean-rooms/latest/userguide/dp-limitations.html) (AWS documentation): a managed clean room that does offer differential privacy.
