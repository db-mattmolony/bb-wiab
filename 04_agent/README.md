# 04 — Web Engagement Agent

A **system prompt** for a tool-calling agent that answers website-engagement
questions using two governed tools from the earlier modules:

1. the **Genie space** from `02_genie_space` (natural-language analytics over the
   `web_engagement` metric view), and
2. the **`fn_conversion_significance` UC table function** created in
   `00_setup/01_generate_synthetic_data.py` (two-proportion z-test on conversion
   rate between two channels — statistical inference Genie can't do).

This module is **prompt + docs only** — there's no bundle or code here. You attach
the tools and paste the prompt in the UI (Agent Bricks or your agent framework of
choice). This keeps the workshop step light and focused on prompt + tool design.

## Files

- `web_engagement_agent.prompt.txt` — the system prompt. Paste it into your agent's
  instructions / system-prompt field.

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
| **`fn_conversion_significance`** | UC table function: two-proportion z-test on conversion rate between two channels (z-score, p-value, 95% significance) | `00_setup/01_generate_synthetic_data.py` |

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
