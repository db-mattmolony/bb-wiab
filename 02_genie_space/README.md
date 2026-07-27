# 02 — Genie Space (Databricks Asset Bundle)

Deploys a **Databricks Genie space** for the `web_engagement` metric view as code, using a
[Databricks Asset Bundle](https://docs.databricks.com/aws/en/dev-tools/bundles/resources#genie_spaces).
Instead of clicking the space together in the UI, you `databricks bundle deploy` it — title,
warehouse, data source, system prompt, sample questions, and example SQL all defined in
`resources/genie_space.yml`.

## Prerequisites

- **Databricks CLI ≥ 1.3.0** — the `genie_spaces` resource was added in v1.3.0 and works only
  with the **direct** deployment engine (set for you in `databricks.yml`). Check with
  `databricks --version`; upgrade with `brew upgrade databricks`.
- Authenticated to your workspace: `databricks auth login`.
- The **`web_engagement` metric view already exists** in your `<catalog>.<schema>` (built in
  module `01_metric_views`). This bundle does not create it — it points the space at it.
- A **SQL warehouse** you can use (you'll pass its ID).

## Deploy

From this `02_genie_space/` directory:

```bash
databricks bundle deploy -t dev \
  --var="catalog=workshop,schema=firstname_lastname,warehouse_id=<your-warehouse-id>"
```

- `catalog` — shared workshop catalog (default `workshop`).
- `schema` — **your** schema, e.g. `jane_smith` (no default — set it).
- `warehouse_id` — the SQL warehouse the space runs queries on.
- `parent_path` — workspace folder for the space (defaults to your user folder).

Validate before deploying, and tear down after:

```bash
databricks bundle validate -t dev --var="schema=firstname_lastname,warehouse_id=<id>"
databricks bundle destroy  -t dev --var="schema=firstname_lastname,warehouse_id=<id>"
```

## What's in the space

- **Data source:** the `web_engagement` metric view only, so answers use the same governed KPI
  definitions as the dashboard. Example SQL uses `MEASURE()`.
- **System prompt** (`text_instructions`): domain framing, the "metric view is the source of
  truth" rule, KPI definitions (bounce, conversion, new vs returning), and the Australian
  financial year (1 Jul – 30 Jun).
- **Example SQL** (`example_question_sqls`): 7 vetted question→SQL pairs. These are the same
  queries that previously lived in `example_queries.sql` — that file has been folded into the
  bundle so there's a single source of truth.
- **Sample questions** (`config.sample_questions`): starter prompts shown to consumers.

## Done in the UI, not in this bundle

Two Genie best-practice levers aren't part of the `serialized_space` schema, so add them in the
Genie Space UI after deploying:

- **Column synonyms** — alternate business terms per field (e.g. "visits" → sessions). These
  live on the Genie space (or UC column), not in the bundle.
- **Benchmarks** — the evaluation questions in the space's Benchmarks tab.
