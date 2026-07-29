# Databricks notebook source
# MAGIC %md
# MAGIC # Workshop in a Box — Add Table & Column Descriptions (Governance)
# MAGIC
# MAGIC Applies meaningful **table and column descriptions** to the three tables created by
# MAGIC `generate_synthetic_data.py`, using `COMMENT ON TABLE` and `ALTER TABLE ... ALTER COLUMN`.
# MAGIC
# MAGIC > **Set your target below.** Edit the two placeholder values in the next cell to your own
# MAGIC > `CATALOG` and `SCHEMA` (the `firstname_lastname` schema you generated data into), then Run All.
# MAGIC
# MAGIC This is **Module 1 (Governance)**. Well-described assets are easier to discover, and the
# MAGIC descriptions feed Genie's understanding and make your metric views and dashboards
# MAGIC self-explanatory. In the live session, try the **✨ AI-generate description** button in
# MAGIC Catalog Explorer first and review its suggestions — this notebook is the curated version.
# MAGIC
# MAGIC **Descriptions follow the Genie best practices.** They read as natural language, not
# MAGIC labelled fields — but a strong *table* description still works in what the table represents,
# MAGIC the kinds of questions it should be used for, how rows come to exist and any rules that
# MAGIC apply, and how it relates to the other tables. A strong *column* description says what the
# MAGIC field is and, where useful, when to use it. (Synonyms are another strong matching lever,
# MAGIC but they live in the Genie Space UI, not in Unity Catalog comments — add those in Module 3.)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1. Set your catalog and schema
# MAGIC
# MAGIC 👇 **Edit these two values** — replace the placeholders with your own.

# COMMAND ----------

# ┌──────────────────────────────────────────────────────────────────┐
# │  EDIT THESE TWO VALUES                                             │
# └──────────────────────────────────────────────────────────────────┘
CATALOG = "mmolony_catalog"          # the shared workshop catalog
SCHEMA  = "bb_workshop"  # <-- CHANGE to your personal schema, e.g. "jane_smith"

# COMMAND ----------

if SCHEMA == "firstname_lastname":
    raise ValueError(
        "SCHEMA is still the placeholder 'firstname_lastname'. "
        "Edit the cell above to your own schema (e.g. 'jane_smith') before running."
    )

spark.sql(f"USE CATALOG `{CATALOG}`")
spark.sql(f"USE SCHEMA `{SCHEMA}`")
print(f"Applying descriptions to {CATALOG}.{SCHEMA}")


def set_column_comment(table, column, comment):
    """Apply a column comment, escaping single quotes for the SQL string literal."""
    safe = comment.replace("'", "''")
    spark.sql(f"ALTER TABLE {table} ALTER COLUMN {column} COMMENT '{safe}'")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. `dim_channel` — table & column descriptions

# COMMAND ----------

spark.sql("""
COMMENT ON TABLE dim_channel IS
'This table lists the acquisition channels a website visitor can arrive through, such as Organic Search, Direct, Paid Search, Social, Email, and Referral, along with the Owned/Earned/Paid group each belongs to. It is the reference table to use whenever a question breaks web sessions down by channel or channel group, for example sessions by channel or which channel converts best. Each channel is recorded as a single row and relates to many rows in fact_web_sessions through channel_key; the table holds no session events itself.'
""")

for col, comment in {
    "channel_key":          "Surrogate key that uniquely identifies the acquisition channel. Used to relate a channel to the sessions that came through it; it is an identifier, not a value to display or aggregate.",
    "channel_name":         "Acquisition channel a visitor arrived through: Organic Search, Direct, Paid Search, Social, Email, or Referral. Use this when a question groups or filters by channel.",
    "channel_group":        "Higher-level grouping of the channel: Owned (Direct, Email), Earned (Organic Search, Social, Referral), or Paid (Paid Search). Use for Owned/Earned/Paid breakdowns.",
    "weight":               "Planned share of total site traffic expected from this channel, set as a channel-mix target. Relevant when comparing the actual traffic split against plan; it is a target, not the measured session count.",
    "base_bounce_rate":     "Benchmark (target) bounce rate for this channel. Relevant when comparing actual bounce performance against target; the actual bounce rate is measured from the session records rather than read from here.",
    "base_conversion_rate": "Benchmark (target) conversion rate for this channel. Relevant when comparing actual conversion against target; the actual conversion rate is measured from the session records rather than read from here.",
}.items():
    set_column_comment("dim_channel", col, comment)

print("dim_channel described.")
display(spark.sql("DESCRIBE TABLE dim_channel"))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3. `dim_page` — table & column descriptions

# COMMAND ----------

spark.sql("""
COMMENT ON TABLE dim_page IS
'This table lists the landing pages and content items on the website, each rolled up into a content group such as Homepage, Get Support, Learn, Research, Get Involved, or About, and classified by page type. It is the reference table to use when a question breaks sessions down by page, content group, or page type, for example which content group has the highest conversion rate. Each page is recorded as a single row and relates to many rows in fact_web_sessions through page_key, where it represents the landing page of the session; the table holds no session events itself.'
""")

for col, comment in {
    "page_key":        "Surrogate key that uniquely identifies the page. Used to relate a page to the sessions that landed on it; it is an identifier, not a value to display or aggregate.",
    "page_title":      "Title of the landing page or content item as shown on the website. Use when a question names or lists individual pages.",
    "content_group":   "Section of the site the page belongs to: Homepage, Get Support, Learn, Research, Get Involved, or About. Use this for questions about site sections rather than individual pages.",
    "page_type":       "Kind of page: 'landing' (section entry point), 'article' (content read), or 'tool' (interactive). Use to compare engagement across page types.",
    "traffic_weight":  "Planned share of landing sessions expected on this page, set as a traffic target. Relevant when comparing the actual landing-page mix against plan; it is a target, not the measured session count.",
    "duration_mult":   "Content-depth weighting for the page, indicating how content-heavy it is and how much longer it is expected to hold attention (higher = deeper content). Relevant when accounting for expected engagement differences between pages.",
}.items():
    set_column_comment("dim_page", col, comment)

print("dim_page described.")
display(spark.sql("DESCRIBE TABLE dim_page"))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4. `fact_web_sessions` — table & column descriptions

# COMMAND ----------

spark.sql("""
COMMENT ON TABLE fact_web_sessions IS
'This table covers data relating to website sessions, describing how visitors engage with the site through their session duration and page views, and what they do through bounce and goal completion. It is the primary table to be used for calculating figures relating to website traffic, engagement, bounce, and conversion, including session counts, trends over time, and breakdowns by channel or content. A row is added whenever a visitor has a session on the website. A session is a bounce when it has a single page view and no goal completion, and it is a conversion when goal_completed is true; a bounced session never converts. Each session is recorded as a single row, tied to a single acquisition channel through channel_key in dim_channel and a single landing page through page_key in dim_page.'
""")

for col, comment in {
    "session_id":            "Unique identifier for the website session. Primary key; one row per visit. Use to count sessions (COUNT of session_id = total sessions).",
    "session_date":          "Calendar date the session occurred. Use for any time-based question; month, quarter, and AU fiscal year are derived downstream in the metric view, so trends should go through those.",
    "channel_key":           "Identifies the acquisition channel the visitor arrived through. Relevant when a question groups or filters sessions by channel or by the Owned/Earned/Paid channel group.",
    "page_key":              "Identifies the landing page for the session. Relevant when a question groups or filters sessions by page, content group, or page type.",
    "session_duration_sec":  "Total length of the session in seconds. Use for engagement questions such as average session duration; bounced sessions are short by definition.",
    "page_views":            "Number of pages viewed during the session (always 1 for a bounce). Use for depth-of-engagement questions.",
    "is_bounce":             "True if the session had a single page view and no goal completion. Use for bounce-rate questions (bounce rate = share of sessions where is_bounce is true).",
    "is_returning_visitor":  "True if the visitor had been to the site before (vs a first-time visitor). Use to compare new vs returning audiences; returning visitors convert at a higher rate.",
    "goal_completed":        "True if the session completed a defined conversion goal (e.g. a sign-up or key action) — this DEFINES a conversion. Use for conversion / goal-completion-rate questions. Only non-bounce sessions can be true.",
}.items():
    set_column_comment("fact_web_sessions", col, comment)

print("fact_web_sessions described.")
display(spark.sql("DESCRIBE TABLE fact_web_sessions"))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 5. `fn_conversion_significance` — a governed Python table function
# MAGIC
# MAGIC A reusable **Python UC function** that runs a two-proportion z-test on conversion rate
# MAGIC between two channels. Like the descriptions above, it is a governed, well-commented asset in
# MAGIC Unity Catalog — Genie, agents, and analysts can call it directly instead of re-deriving the
# MAGIC statistics each time.
# MAGIC
# MAGIC It answers something the metric view and Genie **can't**: they report the two conversion
# MAGIC rates, but they don't tell you whether the difference between them is statistically real or
# MAGIC just noise. That inference is what makes this a genuinely useful governed function.
# MAGIC
# MAGIC A Python UC function is scalar and sandboxed (it can't query tables), so the caller passes
# MAGIC the four counts and the function does the maths with the standard-library `math` module.
# MAGIC Built against your `CATALOG`.`SCHEMA` from the cell at the top.

# COMMAND ----------

spark.sql(f"""
CREATE OR REPLACE FUNCTION `{CATALOG}`.`{SCHEMA}`.fn_conversion_significance(
  sessions_a    INT COMMENT 'Channel A: total number of sessions (must be a positive integer).',
  conversions_a INT COMMENT 'Channel A: number of those sessions that converted / completed the goal (0 to sessions_a).',
  sessions_b    INT COMMENT 'Channel B: total number of sessions (must be a positive integer).',
  conversions_b INT COMMENT 'Channel B: number of those sessions that converted / completed the goal (0 to sessions_b).'
)
RETURNS STRUCT<
  conv_rate_a: DOUBLE,
  conv_rate_b: DOUBLE,
  rate_difference: DOUBLE,
  z_score: DOUBLE,
  p_value: DOUBLE,
  significant_at_95pct: BOOLEAN
>
LANGUAGE PYTHON
COMMENT 'Tests whether the difference in conversion rate between two channels is statistically significant, using a two-proportion z-test. Inputs are each channel''s total sessions and converted sessions (four integers). Returns a struct: conv_rate_a and conv_rate_b (each channel''s conversion rate, 0-1), rate_difference (A minus B), z_score (the test statistic), p_value (two-sided), and significant_at_95pct (true when |z| > 1.96). Use this to judge whether a gap in conversion is real or just noise. This is statistical inference the Genie space and web_engagement metric view cannot do: they report the two conversion rates but cannot test whether the difference between them is significant. The function cannot read tables itself, so fetch the four counts first (e.g. from Genie) and pass them in. Returns NULL if either channel has zero or missing sessions.'
AS $$
import math

if sessions_a is None or sessions_b is None or sessions_a <= 0 or sessions_b <= 0:
    return None

p_a = conversions_a / sessions_a
p_b = conversions_b / sessions_b
p_pool = (conversions_a + conversions_b) / (sessions_a + sessions_b)

se = math.sqrt(p_pool * (1 - p_pool) * (1 / sessions_a + 1 / sessions_b))
z = 0.0 if se == 0 else (p_a - p_b) / se

# two-sided p-value from the standard normal: P(|Z| > |z|) = erfc(|z| / sqrt(2))
p_value = math.erfc(abs(z) / math.sqrt(2))

return {{
    "conv_rate_a": p_a,
    "conv_rate_b": p_b,
    "rate_difference": p_a - p_b,
    "z_score": z,
    "p_value": p_value,
    "significant_at_95pct": abs(z) > 1.959964,
}}
$$
""")

print("fn_conversion_significance created.")

# Quick check — is Email's conversion edge over Paid Search significant? Pull the counts, then call.
display(spark.sql(f"""
WITH counts AS (
  SELECT c.channel_name,
         COUNT(*)                           AS n,
         SUM(CAST(f.goal_completed AS INT)) AS conv
  FROM `{CATALOG}`.`{SCHEMA}`.fact_web_sessions f
  JOIN `{CATALOG}`.`{SCHEMA}`.dim_channel c USING (channel_key)
  WHERE c.channel_name IN ('Email', 'Paid Search')
  GROUP BY c.channel_name
),
ab AS (
  SELECT MAX(CASE WHEN channel_name = 'Email'       THEN n    END) AS na,
         MAX(CASE WHEN channel_name = 'Email'       THEN conv END) AS ca,
         MAX(CASE WHEN channel_name = 'Paid Search' THEN n    END) AS nb,
         MAX(CASE WHEN channel_name = 'Paid Search' THEN conv END) AS cb
  FROM counts
)
SELECT `{CATALOG}`.`{SCHEMA}`.fn_conversion_significance(na, ca, nb, cb) AS test
FROM ab
"""))

# COMMAND ----------

# MAGIC %md
# MAGIC ## Done ✅
# MAGIC
# MAGIC All three tables now carry table- and column-level descriptions. Check them in **Catalog
# MAGIC Explorer** — they show up in search, in Genie's understanding of the data, and in the
# MAGIC metric view and dashboard you build next.
# MAGIC
# MAGIC **Optional next step:** add **tags** (e.g. `layer` = `gold`, `domain` = `web_analytics`) and
# MAGIC mark the tables **Certified** so trusted assets surface first in search and Genie.
