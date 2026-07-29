# 04 — Web Engagement Agent

A **system prompt** for a tool-calling agent that answers website-engagement
questions using two governed tools from the earlier modules:

1. the **Genie space** from `02_genie_space` (natural-language analytics over the
   `web_engagement` metric view), and
2. the **`fn_conversion_significance` Python UC function** created in
   `00_setup/01_generate_synthetic_data.py` (two-proportion z-test on conversion
   rate — statistical inference Genie can't do; you pass it the two channels' counts).

This module is **prompt + docs only** — there's no bundle or code here. You attach
the tools and paste the prompt in the UI (Agent Bricks or your agent framework of
choice). This keeps the workshop step light and focused on prompt + tool design.

## Files

- `web_engagement_agent.prompt.txt` — the system prompt. Paste it into your agent's
  instructions / system-prompt field.
- `example_questions_both_tools.txt` — questions that exercise both tools at once.
- `01_agent_evaluation.py` — a Databricks notebook that evaluates the deployed agent
  with MLflow 3 GenAI evaluation (grades existing traces, calls the live agent app,
  and scores against a curated ground-truth set). See "Evaluate the agent" below.

## Prerequisites

You need the earlier modules built in **your own** `<catalog>.<schema>`:

- `fact_web_sessions`, `dim_channel`, `dim_page` and the
  `fn_conversion_significance` function (module `00_setup`).
- The `web_engagement` metric view (module `01_metric_views`).
- The deployed **Genie space** (module `02_genie_space`).

## Attach the tools

The prompt assumes the agent has exactly these two tools:

| Tool | What it is | Where it comes from |
|---|---|---|
| **Web Engagement (Genie)** | Genie space over the `web_engagement` metric view | `02_genie_space` |
| **`fn_conversion_significance`** | Python UC function: two-proportion z-test on conversion rate (takes each channel's session + conversion counts; returns z-score, p-value, 95% significance) | `00_setup/01_generate_synthetic_data.py` |

In **Agent Bricks** (Multi-Agent Supervisor), add the Genie space as a Genie-space
sub-agent and add `{catalog}.{schema}.fn_conversion_significance` as a Unity Catalog
function tool, then paste the prompt as the supervisor's instructions. In a
code-based agent, register the same Genie space and UC function as tools and set the
prompt as the system message.

## Try it

Questions that exercise each tool:

- **Genie:** "How did sessions trend over this financial year?", "Compare bounce
  rate for Paid Search vs Organic Search.", "Do returning visitors convert better?"
- **`fn_conversion_significance`:** "Is Email significantly better at converting than
  Paid Search?", "Is the conversion gap between Organic Search and Direct real or
  just noise?"
- **Both:** "Which channel converts best, and is its edge over Paid Search
  statistically significant?"

## Evaluate the agent

Once you've built the agent as a **Databricks App** in the UI, run
`01_agent_evaluation.py` to score it with
[MLflow 3 GenAI evaluation](https://docs.databricks.com/aws/en/mlflow3/genai/eval-monitor/).
Set two widgets at the top:

- `mlflow_experiment_name` — the MLflow experiment the agent logs traces to.
- `agent_app_name` — the name of the deployed agent app.

The notebook scores the agent three ways: (1) on its **existing traces**, (2) **live**
by calling the deployed app over HTTP (OAuth token-exchange to the app's `/responses`
endpoint), and (3) against a small **ground-truth** question set. Scorers include
`RelevanceToQuery`, `Safety`, `ToolCallEfficiency`, `Correctness`, and two custom
`Guidelines` judges (scope + significance-reporting). Results land in the experiment's
**Evaluations** tab — use them to iterate on the system prompt and tool wiring.

> Adapted from the Databricks AI workshops
> [`01_simple_agent_evaluation`](https://github.com/AnanyaDBJ/databricks-ai-workshops/blob/main/simple/01_simple_agent_evaluation.ipynb).
