# Databricks notebook source
# MAGIC %md
# MAGIC # Workshop in a Box — Synthetic Data Generator
# MAGIC
# MAGIC Generates a small **website / digital-engagement** gold-layer star schema into *your own*
# MAGIC schema, so you have data to build governance, metric views, a Genie space, and a dashboard on.
# MAGIC
# MAGIC > **⚠️ Synthetic data only.** These are made-up website traffic records. They contain **no real
# MAGIC > data** and **nothing about mental health, crisis contacts, or individuals**. Do not load real
# MAGIC > Beyond Blue data into this workshop environment.
# MAGIC
# MAGIC **What it creates** (in `<catalog>.<schema>`):
# MAGIC
# MAGIC | Table | Grain | Rows |
# MAGIC |---|---|---|
# MAGIC | `dim_channel` | one row per acquisition channel | 6 |
# MAGIC | `dim_page` | one row per landing page / content group | 15 |
# MAGIC | `fact_web_sessions` | one row per website session | `num_sessions` (default 150k) |
# MAGIC
# MAGIC Pure PySpark — no external libraries to install. Runs on **serverless** in ~1–2 minutes.
# MAGIC
# MAGIC Tables are created **without** column/table comments on purpose — adding those is your
# MAGIC first exercise in **Module 1 (Governance)**.

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1. Configure — set the widgets
# MAGIC
# MAGIC Set **`catalog`** (the shared workshop catalog) and **`schema`** (your personal schema,
# MAGIC named `firstname_lastname`) in the widget bar at the top of the notebook, then run all cells.

# COMMAND ----------

# Create your own inputs in this location
catalog = "mmolony_catalog"
schema = "bb_workshop"
num_sessions = 100000

# Guard rails — refuse to run against the wrong place.
if not catalog:
    raise ValueError("The 'catalog' widget is empty. Set it to the shared workshop catalog (e.g. 'workshop').")
if not schema:
    raise ValueError(
        "The 'schema' widget is empty. Set it to your personal schema, e.g. 'jane_smith'. "
        "Everyone works in their own schema so nobody overwrites a neighbour's tables."
    )
if num_sessions < 1000:
    raise ValueError("'num_sessions' is too small to show trends — use at least 1000 (default 150000).")

print(f"Target location : {catalog}.{schema}")
print(f"Sessions to gen : {num_sessions:,}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. Create your schema and select it
# MAGIC
# MAGIC Creates the schema if it doesn't exist (needs `CREATE SCHEMA` on the catalog, granted by the
# MAGIC workshop admin), then sets it as the default for the rest of the notebook.

# COMMAND ----------

spark.sql(f"CREATE SCHEMA IF NOT EXISTS `{catalog}`.`{schema}`")
spark.sql(f"USE CATALOG `{catalog}`")
spark.sql(f"USE SCHEMA `{schema}`")
print(f"Using {catalog}.{schema}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3. Dimension: `dim_channel`
# MAGIC
# MAGIC Six acquisition channels grouped into Owned / Earned / Paid. The `weight` column drives how
# MAGIC common each channel is in the fact table (Organic + Direct dominate — never a uniform split).

# COMMAND ----------

from pyspark.sql import functions as F

# (channel_key, channel_name, channel_group, weight, base_bounce_rate, base_conversion_rate)
channels = [
    (1, "Organic Search", "Earned", 0.34, 0.42, 0.055),
    (2, "Direct",         "Owned",  0.24, 0.38, 0.070),
    (3, "Paid Search",    "Paid",   0.15, 0.63, 0.030),  # high bounce, low conversion — the "story"
    (4, "Social",         "Earned", 0.13, 0.58, 0.035),
    (5, "Email",          "Owned",  0.09, 0.30, 0.110),  # loyal audience — best conversion
    (6, "Referral",       "Earned", 0.05, 0.45, 0.060),
]

dim_channel = spark.createDataFrame(
    channels,
    "channel_key int, channel_name string, channel_group string, "
    "weight double, base_bounce_rate double, base_conversion_rate double",
)

(dim_channel.write.mode("overwrite").format("delta").saveAsTable("dim_channel"))
display(spark.table("dim_channel"))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4. Dimension: `dim_page`
# MAGIC
# MAGIC Fifteen pages rolled up into content groups. `duration_mult` lengthens sessions on
# MAGIC content-heavy sections (Learn / Research) and `traffic_weight` skews traffic toward the
# MAGIC Homepage and Get Support hubs.

# COMMAND ----------

# (page_key, page_title, content_group, page_type, traffic_weight, duration_mult)
pages = [
    (1,  "Home",                     "Homepage",     "landing", 0.22, 0.8),
    (2,  "Get Support Overview",     "Get Support",  "landing", 0.16, 1.0),
    (3,  "Support Service Options",  "Get Support",  "article", 0.09, 1.2),
    (4,  "Immediate Support",        "Get Support",  "landing", 0.07, 0.7),
    (5,  "Learn Overview",           "Learn",        "landing", 0.08, 1.3),
    (6,  "Understanding Wellbeing",  "Learn",        "article", 0.06, 1.6),
    (7,  "Managing Everyday Stress", "Learn",        "article", 0.05, 1.6),
    (8,  "Self-care Toolkit",        "Learn",        "tool",    0.04, 1.9),
    (9,  "Research Overview",        "Research",     "landing", 0.03, 1.4),
    (10, "Latest Reports",           "Research",     "article", 0.03, 1.7),
    (11, "Get Involved Overview",    "Get Involved", "landing", 0.05, 1.0),
    (12, "Fundraise",                "Get Involved", "landing", 0.03, 1.1),
    (13, "Volunteer",                "Get Involved", "article", 0.02, 1.2),
    (14, "About Us",                 "About",        "landing", 0.03, 0.9),
    (15, "Contact",                  "About",        "landing", 0.04, 0.6),
]

dim_page = spark.createDataFrame(
    pages,
    "page_key int, page_title string, content_group string, page_type string, "
    "traffic_weight double, duration_mult double",
)

(dim_page.write.mode("overwrite").format("delta").saveAsTable("dim_page"))
display(spark.table("dim_page"))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 5. Fact: `fact_web_sessions`
# MAGIC
# MAGIC One row per session over an ~18-month window. The generator bakes in a business story so the
# MAGIC later modules have something to *find*:
# MAGIC
# MAGIC - a gentle **upward traffic trend** with a **weekend dip**;
# MAGIC - a two-week **campaign spike** (Paid Search + Social surge) in the recent past;
# MAGIC - **Paid Search** bounces high and converts low; **Email** and **returning visitors** convert best;
# MAGIC - **Learn / Research** pages hold attention longer.
# MAGIC
# MAGIC We assign channel/page by weighted random pick, join to the dimensions to pull their
# MAGIC behavioural rates, derive the measures, then drop the helper columns so the fact table holds
# MAGIC **keys + measures only** (a clean star schema).

# COMMAND ----------

SEED = 42
WINDOW_DAYS = 547  # ~18 months

# Map a uniform [0,1) random value onto a key by cumulative weight — a weighted random pick
# expressed as a nested CASE so it runs entirely in Spark (no driver-side loops over rows).
_ch = [(c[0], c[3]) for c in channels]  # (channel_key, weight)
_pg = [(p[0], p[4]) for p in pages]     # (page_key, traffic_weight)

def cumulative_case(rand_expr, pairs):
    total = sum(w for _, w in pairs)
    cum, whens = 0.0, []
    for key, w in pairs:
        cum += w / total
        whens.append((cum, key))
    expr = F.lit(whens[-1][1])
    for threshold, key in reversed(whens[:-1]):
        expr = F.when(F.col(rand_expr) < F.lit(threshold), F.lit(key)).otherwise(expr)
    return expr

base = (
    spark.range(0, num_sessions)
    .withColumnRenamed("id", "session_id")
    # deterministic-but-varied random streams via different seeds
    .withColumn("r_day", F.rand(SEED + 1))
    .withColumn("r_ch", F.rand(SEED + 2))
    .withColumn("r_pg", F.rand(SEED + 3))
    .withColumn("r_bounce", F.rand(SEED + 4))
    .withColumn("r_conv", F.rand(SEED + 5))
    .withColumn("r_ret", F.rand(SEED + 6))
    .withColumn("r_dur", F.rand(SEED + 7))
    .withColumn("r_views", F.rand(SEED + 8))
)

# Date: skew toward recent days (upward trend) using a power curve, then map onto the window.
base = base.withColumn(
    "day_offset",
    F.floor(F.pow(F.col("r_day"), F.lit(0.7)) * F.lit(WINDOW_DAYS)).cast("int"),
).withColumn(
    "session_date",
    F.expr(f"date_add(date_sub(current_date(), {WINDOW_DAYS}), day_offset)"),
)

# Weekend dip and a recent 2-week campaign spike window.
base = (
    base.withColumn("dow", F.dayofweek("session_date"))  # 1=Sun ... 7=Sat
    .withColumn("is_weekend", F.col("dow").isin(1, 7))
    .withColumn(
        "days_ago", F.datediff(F.current_date(), F.col("session_date"))
    )
    .withColumn("in_campaign", (F.col("days_ago") >= 30) & (F.col("days_ago") < 44))
)

# Assign channel & page by weighted pick; during the campaign window, push ~70% of sessions
# onto Paid Search + Social to create the spike, otherwise keep the normal weighted mix.
base = base.withColumn("channel_key", cumulative_case("r_ch", _ch))
base = base.withColumn(
    "channel_key",
    F.when(F.col("in_campaign") & (F.col("r_ch") < 0.45), F.lit(3))  # Paid Search
    .when(F.col("in_campaign") & (F.col("r_ch") < 0.70), F.lit(4))   # Social
    .otherwise(F.col("channel_key")),
)
base = base.withColumn("page_key", cumulative_case("r_pg", _pg))

# Join to dims to pull behavioural rates.
fact = (
    base.join(dim_channel.select("channel_key", "base_bounce_rate", "base_conversion_rate"), "channel_key")
    .join(dim_page.select("page_key", "duration_mult"), "page_key")
)

# Returning visitor (~38%), converts better than new visitors.
fact = fact.withColumn("is_returning_visitor", F.col("r_ret") < F.lit(0.38))

# Bounce: base rate per channel, lower on weekends slightly, higher for brand-new landings.
fact = fact.withColumn(
    "is_bounce",
    F.col("r_bounce") < (F.col("base_bounce_rate") + F.when(F.col("is_returning_visitor"), F.lit(-0.08)).otherwise(F.lit(0.05))),
)

# Session duration (seconds): log-normal-ish via -ln(u), scaled by page content weight; bounces are short.
fact = fact.withColumn(
    "session_duration_sec",
    F.when(F.col("is_bounce"), (F.lit(5) + F.col("r_dur") * F.lit(25)).cast("int")).otherwise(
        F.greatest(
            F.lit(10),
            (-F.log(F.col("r_dur") + F.lit(1e-6)) * F.lit(70) * F.col("duration_mult")).cast("int"),
        )
    ),
)

# Page views: 1 if bounce, else skewed 2..12.
fact = fact.withColumn(
    "page_views",
    F.when(F.col("is_bounce"), F.lit(1)).otherwise((F.lit(2) + F.floor(F.pow(F.col("r_views"), F.lit(2)) * F.lit(10))).cast("int")),
)

# Goal completion: only non-bounce sessions convert; returning visitors get a lift.
fact = fact.withColumn(
    "goal_completed",
    (~F.col("is_bounce"))
    & (F.col("r_conv") < (F.col("base_conversion_rate") + F.when(F.col("is_returning_visitor"), F.lit(0.05)).otherwise(F.lit(0.0)))),
)

# Final star-schema shape: keys + measures only.
fact_final = fact.select(
    "session_id",
    "session_date",
    "channel_key",
    "page_key",
    "session_duration_sec",
    "page_views",
    "is_bounce",
    "is_returning_visitor",
    "goal_completed",
)

(fact_final.write.mode("overwrite").format("delta").saveAsTable("fact_web_sessions"))
print(f"Wrote {catalog}.{schema}.fact_web_sessions")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 6. Validate — did the story land?
# MAGIC
# MAGIC Quick sanity checks. You should see three tables, ~`num_sessions` fact rows, and a clear
# MAGIC spread across channels (Paid Search bouncing highest, Email converting best).

# COMMAND ----------

print("Tables in your schema:")
display(spark.sql("SHOW TABLES"))

print("Row counts:")
for t in ["dim_channel", "dim_page", "fact_web_sessions"]:
    print(f"  {t:20s} {spark.table(t).count():>10,}")

# COMMAND ----------

# MAGIC %md
# MAGIC **Bounce & conversion by channel** — Paid Search should bounce highest and convert lowest;
# MAGIC Email should convert best. If you see that pattern, your data is ready.

# COMMAND ----------

display(
    spark.sql(
        """
        SELECT c.channel_name,
               c.channel_group,
               COUNT(*)                                        AS sessions,
               ROUND(AVG(CAST(f.is_bounce AS DOUBLE)), 3)      AS bounce_rate,
               ROUND(AVG(CAST(f.goal_completed AS DOUBLE)), 3) AS conversion_rate,
               ROUND(AVG(f.session_duration_sec), 0)           AS avg_duration_sec
        FROM fact_web_sessions f
        JOIN dim_channel c USING (channel_key)
        GROUP BY c.channel_name, c.channel_group
        ORDER BY sessions DESC
        """
    )
)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Done ✅
# MAGIC
# MAGIC You now have `dim_channel`, `dim_page`, and `fact_web_sessions` in your schema.
# MAGIC
# MAGIC Next up — **Module 1 (Governance)**: add table and column descriptions, try AI-generated
# MAGIC comments, and tag these tables. (That's why they were created without comments here.)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 7. UC function: `fn_conversion_significance`
# MAGIC
# MAGIC A Unity Catalog table function that runs a **two-proportion z-test** on conversion rate
# MAGIC between two acquisition channels — returning each rate, the difference, the z-score, an
# MAGIC (approximate) two-sided p-value, and whether the gap is significant at 95%.
# MAGIC
# MAGIC This is deliberately something the Genie space / metric view **can't** do: they can *report*
# MAGIC two conversion rates, but they can't tell you whether the difference between them is real or
# MAGIC just noise. That statistical inference is what makes this a worthwhile agent tool (rather
# MAGIC than a ranking Genie would happily generate itself). Created in your own `<catalog>.<schema>`.

# COMMAND ----------

spark.sql(
    f"""
    CREATE OR REPLACE FUNCTION `{catalog}`.`{schema}`.fn_conversion_significance(
      p_channel_a STRING COMMENT 'First channel name to compare, e.g. "Email".',
      p_channel_b STRING COMMENT 'Second channel name to compare, e.g. "Paid Search".'
    )
    RETURNS TABLE (
      channel_a STRING, channel_b STRING,
      sessions_a BIGINT, sessions_b BIGINT,
      conv_rate_a DOUBLE, conv_rate_b DOUBLE,
      rate_difference DOUBLE, z_score DOUBLE, p_value DOUBLE,
      significant_at_95pct BOOLEAN
    )
    COMMENT 'Two-proportion z-test comparing conversion rate between two acquisition channels. Returns each channel''s sessions and conversion rate, the difference, the z-score, an (approximate) two-sided p-value, and whether the difference is statistically significant at 95%. Use this to judge whether a gap in conversion between two channels is real or just noise. This is statistical inference: the Genie space and web_engagement metric view can report the two conversion rates but cannot test whether their difference is significant.'
    RETURN
      -- Per-channel counts. Kept parameter-free: a UDF parameter can't appear inside an
      -- aggregate CASE, a correlated subquery, or a window frame, so we aggregate all
      -- channels then pick A and B by row-level filter below.
      WITH agg AS (
        SELECT c.channel_name,
               COUNT(*)                              AS n,
               SUM(CAST(f.goal_completed AS DOUBLE)) AS conv
        FROM `{catalog}`.`{schema}`.fact_web_sessions f
        JOIN `{catalog}`.`{schema}`.dim_channel c USING (channel_key)
        GROUP BY c.channel_name
      ),
      ab AS (
        SELECT a.n AS n_a, a.conv AS c_a, b.n AS n_b, b.conv AS c_b
        FROM (SELECT n, conv FROM agg WHERE channel_name = p_channel_a) a
        CROSS JOIN (SELECT n, conv FROM agg WHERE channel_name = p_channel_b) b
      ),
      calc AS (
        SELECT n_a, n_b,
               c_a / n_a AS p_a,
               c_b / n_b AS p_b,
               (c_a + c_b) / (n_a + n_b) AS p_pool
        FROM ab
      ),
      z AS (
        SELECT n_a, n_b, p_a, p_b,
               (p_a - p_b) / SQRT(p_pool * (1 - p_pool) * (1.0/n_a + 1.0/n_b)) AS zval
        FROM calc
      ),
      approx AS (
        -- Two-sided p-value = 1 - erf(|z|/sqrt(2)). Databricks SQL has no erf(), so erf is
        -- approximated with Abramowitz & Stegun 7.1.26 (accurate to ~1e-7).
        SELECT n_a, n_b, p_a, p_b, zval,
               ABS(zval) / SQRT(2.0)                             AS t_in,
               1.0 / (1.0 + 0.3275911 * (ABS(zval) / SQRT(2.0))) AS t
        FROM z
      )
      SELECT
        p_channel_a AS channel_a,
        p_channel_b AS channel_b,
        n_a AS sessions_a,
        n_b AS sessions_b,
        p_a AS conv_rate_a,
        p_b AS conv_rate_b,
        p_a - p_b AS rate_difference,
        zval AS z_score,
        (((((1.061405429 * t - 1.453152027) * t) + 1.421413741) * t - 0.284496736) * t + 0.254829592) * t * EXP(-t_in * t_in) AS p_value,
        zval IS NOT NULL AND ABS(zval) > 1.959964 AS significant_at_95pct
      FROM approx
    """
)
print(f"Created function {catalog}.{schema}.fn_conversion_significance")

# Quick check — is Email's conversion edge over Paid Search statistically significant?
display(spark.sql(f"SELECT * FROM `{catalog}`.`{schema}`.fn_conversion_significance('Email', 'Paid Search')"))

# COMMAND ----------



