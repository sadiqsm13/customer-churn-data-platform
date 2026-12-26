from __future__ import annotations

import shutil
import time
from pathlib import Path
from typing import Any

from src.common.audit import record_stage_run
from src.common.logging_utils import get_logger, log_event

logger = get_logger(__name__)


def _build_spark_session(spark_cfg: dict[str, Any] | None = None):
    from pyspark.sql import SparkSession

    cfg = spark_cfg or {}
    return (
        SparkSession.builder.appName(cfg.get("app_name", "CustomerChurnSilverETL"))
        .master(cfg.get("master", "local[*]"))
        .config("spark.sql.shuffle.partitions", str(cfg.get("shuffle_partitions", 8)))
        .config("spark.sql.session.timeZone", cfg.get("timezone", "UTC"))
        .config("spark.driver.memory", cfg.get("driver_memory", "2g"))
        .config("spark.ui.enabled", "false")
        .config("spark.sql.parquet.compression.codec", "snappy")
        .getOrCreate()
    )


def _norm_segment_expr(col_expr):
    from pyspark.sql import functions as F

    cleaned = F.lower(F.trim(col_expr))
    return (
        F.when(cleaned == "smb", F.lit("SMB"))
        .when(cleaned.isin("mid-market", "mid_market", "midmarket"), F.lit("Mid-Market"))
        .when(cleaned == "enterprise", F.lit("Enterprise"))
        .otherwise(F.initcap(F.trim(col_expr)))
    )


def _write_clean_parquet(df, target_dir: Path, partition_col: str | None = None) -> int:
    if target_dir.exists():
        shutil.rmtree(target_dir)
    target_dir.parent.mkdir(parents=True, exist_ok=True)
    count = df.count()
    writer = df.write.mode("overwrite")
    if partition_col:
        writer = writer.partitionBy(partition_col)
    writer.parquet(str(target_dir))
    return count


def transform_bronze_to_silver_spark(
    *,
    bronze_dir: str | Path,
    silver_dir: str | Path,
    batch_date: str,
    run_id: str,
    spark_cfg: dict[str, Any] | None = None,
    warehouse_path: str | Path | None = None,
) -> dict[str, Any]:
    """Run PySpark Silver ETL: clean, deduplicate, type-cast, and build SCD Type 2 history."""
    from pyspark.sql import Window
    from pyspark.sql import functions as F

    bronze_root = Path(bronze_dir)
    silver_root = Path(silver_dir)
    spark = _build_spark_session(spark_cfg)
    spark.sparkContext.setLogLevel("ERROR")
    stats: dict[str, Any] = {}

    try:
        # 1. Plans reference table
        t0 = time.perf_counter()
        raw_plans = spark.read.parquet(str(bronze_root / "plans"))
        plans_in = raw_plans.count()
        plans_dedup = Window.partitionBy("plan_id").orderBy(F.col("_ingested_at").desc())
        silver_plans = (
            raw_plans.withColumn("rn", F.row_number().over(plans_dedup))
            .filter(F.col("rn") == 1)
            .select(
                F.trim(F.col("plan_id")).alias("plan_id"),
                F.trim(F.col("plan_name")).alias("plan_name"),
                F.col("monthly_charge").cast("double").alias("monthly_charge"),
                F.col("tier_rank").cast("int").alias("tier_rank"),
                F.col("seat_limit").cast("int").alias("seat_limit"),
            )
        )
        plans_out = _write_clean_parquet(silver_plans, silver_root / "plans")
        dur = time.perf_counter() - t0
        stats["plans"] = {"rows_in": plans_in, "rows_out": plans_out, "duration_sec": round(dur, 4)}
        if warehouse_path:
            record_stage_run(
                warehouse_path,
                run_id=run_id,
                batch_date=batch_date,
                stage="silver_transform",
                dataset="plans",
                status="SUCCESS",
                rows_in=plans_in,
                rows_out=plans_out,
                duration_sec=dur,
                engine="pyspark",
            )

        # 2. Customers SCD Type 2 (deduplicate -> collapse unchanged consecutive states -> window valid_to)
        t0 = time.perf_counter()
        raw_cust = spark.read.parquet(str(bronze_root / "customers"))
        cust_in = raw_cust.count()
        cleaned_cust = raw_cust.select(
            F.trim(F.col("customer_id")).alias("customer_id"),
            F.trim(F.col("customer_name")).alias("customer_name"),
            F.when(F.trim(F.col("email")) == "", F.lit(None))
            .otherwise(F.lower(F.trim(F.col("email"))))
            .alias("email"),
            _norm_segment_expr(F.col("segment")).alias("segment"),
            F.trim(F.col("region")).alias("region"),
            F.lower(F.trim(F.col("acquisition_channel"))).alias("acquisition_channel"),
            F.upper(F.trim(F.col("plan_id"))).alias("plan_id"),
            F.lower(F.trim(F.col("status"))).alias("status"),
            F.col("monthly_charge").cast("double").alias("monthly_charge"),
            F.to_date(F.col("signup_date")).alias("signup_date"),
            F.to_timestamp(F.col("updated_at")).alias("updated_at"),
        ).withColumn(
            "row_hash",
            F.sha2(
                F.concat_ws(
                    "||",
                    F.coalesce(F.col("segment"), F.lit("")),
                    F.coalesce(F.col("region"), F.lit("")),
                    F.coalesce(F.col("plan_id"), F.lit("")),
                    F.coalesce(F.col("status"), F.lit("")),
                    F.coalesce(F.col("monthly_charge").cast("string"), F.lit("")),
                ),
                256,
            ),
        )

        # Deduplicate exact CDC replays on (customer_id, updated_at)
        dedup_win = Window.partitionBy("customer_id", "updated_at").orderBy(F.col("row_hash").asc())
        dedup_cust = cleaned_cust.withColumn("rn", F.row_number().over(dedup_win)).filter(F.col("rn") == 1).drop("rn")

        # Keep only state transitions where tracked attributes actually changed
        hist_win = Window.partitionBy("customer_id").orderBy(F.col("updated_at").asc())
        with_prev = dedup_cust.withColumn("prev_hash", F.lag("row_hash").over(hist_win))
        changed_only = with_prev.filter(
            F.col("prev_hash").isNull() | (F.col("prev_hash") != F.col("row_hash"))
        ).drop("prev_hash")

        scd_win = Window.partitionBy("customer_id").orderBy(F.col("updated_at").asc())
        silver_cust_scd2 = (
            changed_only.withColumn("valid_from", F.col("updated_at"))
            .withColumn("next_valid_from", F.lead("updated_at").over(scd_win))
            .withColumn(
                "valid_to",
                F.coalesce(
                    F.expr("next_valid_from - INTERVAL 1 MICROSECOND"),
                    F.to_timestamp(F.lit("9999-12-31 23:59:59")),
                ),
            )
            .withColumn("is_current", F.col("next_valid_from").isNull())
            .withColumn(
                "customer_sk",
                F.sha2(F.concat_ws("||", F.col("customer_id"), F.col("valid_from").cast("string")), 256).substr(1, 20),
            )
            .select(
                "customer_sk",
                "customer_id",
                "customer_name",
                "email",
                "segment",
                "region",
                "acquisition_channel",
                "plan_id",
                "status",
                "monthly_charge",
                "signup_date",
                "valid_from",
                "valid_to",
                "is_current",
                "row_hash",
            )
        )
        cust_scd2_out = _write_clean_parquet(silver_cust_scd2, silver_root / "customers_scd2")
        silver_cust_current = silver_cust_scd2.filter(F.col("is_current")).drop("valid_to", "is_current")
        cust_curr_out = _write_clean_parquet(silver_cust_current, silver_root / "customers_current")
        dur = time.perf_counter() - t0
        stats["customers_scd2"] = {
            "rows_in": cust_in,
            "rows_out": cust_scd2_out,
            "current_customers": cust_curr_out,
            "duration_sec": round(dur, 4),
        }
        if warehouse_path:
            record_stage_run(
                warehouse_path,
                run_id=run_id,
                batch_date=batch_date,
                stage="silver_transform",
                dataset="customers_scd2",
                status="SUCCESS",
                rows_in=cust_in,
                rows_out=cust_scd2_out,
                duration_sec=dur,
                engine="pyspark",
                details={"current_customers": cust_curr_out},
            )

        # 3. Subscriptions
        t0 = time.perf_counter()
        raw_subs = spark.read.parquet(str(bronze_root / "subscriptions"))
        subs_in = raw_subs.count()
        sub_win = Window.partitionBy("subscription_id").orderBy(F.to_timestamp("updated_at").desc(), F.col("_ingested_at").desc())
        silver_subs = (
            raw_subs.withColumn("rn", F.row_number().over(sub_win))
            .filter(F.col("rn") == 1)
            .select(
                F.trim(F.col("subscription_id")).alias("subscription_id"),
                F.trim(F.col("customer_id")).alias("customer_id"),
                F.upper(F.trim(F.col("plan_id"))).alias("plan_id"),
                F.to_date(F.col("billing_month")).alias("billing_month"),
                F.col("mrr_amount").cast("double").alias("mrr_amount"),
                F.upper(F.trim(F.col("currency"))).alias("currency"),
                F.lower(F.trim(F.col("payment_status"))).alias("payment_status"),
                (F.lower(F.trim(F.col("auto_renew"))) == "true").alias("auto_renew"),
                F.to_timestamp(F.col("updated_at")).alias("updated_at"),
            )
        )
        subs_out = _write_clean_parquet(silver_subs, silver_root / "subscriptions")
        dur = time.perf_counter() - t0
        stats["subscriptions"] = {"rows_in": subs_in, "rows_out": subs_out, "duration_sec": round(dur, 4)}
        if warehouse_path:
            record_stage_run(
                warehouse_path,
                run_id=run_id,
                batch_date=batch_date,
                stage="silver_transform",
                dataset="subscriptions",
                status="SUCCESS",
                rows_in=subs_in,
                rows_out=subs_out,
                duration_sec=dur,
                engine="pyspark",
            )

        # 4. Usage events (dedup + partition by event_date for pruning)
        t0 = time.perf_counter()
        raw_usage = spark.read.parquet(str(bronze_root / "usage_events"))
        usage_in = raw_usage.count()
        usage_win = Window.partitionBy("event_id").orderBy(F.col("_ingested_at").desc())
        silver_usage = (
            raw_usage.withColumn("rn", F.row_number().over(usage_win))
            .filter(F.col("rn") == 1)
            .withColumn("event_ts", F.to_timestamp(F.col("event_ts")))
            .filter(F.col("event_ts").isNotNull())
            .select(
                F.trim(F.col("event_id")).alias("event_id"),
                F.trim(F.col("customer_id")).alias("customer_id"),
                "event_ts",
                F.to_date(F.col("event_ts")).alias("event_date"),
                F.lower(F.trim(F.col("event_type"))).alias("event_type"),
                F.greatest(F.lit(0), F.col("duration_sec").cast("int")).alias("duration_sec"),
                F.lower(F.trim(F.col("feature_area"))).alias("feature_area"),
                F.lower(F.trim(F.col("client_platform"))).alias("client_platform"),
            )
        )
        usage_out = _write_clean_parquet(silver_usage, silver_root / "usage_events")
        dur = time.perf_counter() - t0
        stats["usage_events"] = {"rows_in": usage_in, "rows_out": usage_out, "duration_sec": round(dur, 4)}
        if warehouse_path:
            record_stage_run(
                warehouse_path,
                run_id=run_id,
                batch_date=batch_date,
                stage="silver_transform",
                dataset="usage_events",
                status="SUCCESS",
                rows_in=usage_in,
                rows_out=usage_out,
                duration_sec=dur,
                engine="pyspark",
            )

        # 5. Support tickets
        t0 = time.perf_counter()
        raw_tkt = spark.read.parquet(str(bronze_root / "support_tickets"))
        tkt_in = raw_tkt.count()
        tkt_win = Window.partitionBy("ticket_id").orderBy(F.to_timestamp("updated_at").desc(), F.col("_ingested_at").desc())
        silver_tkt = (
            raw_tkt.withColumn("rn", F.row_number().over(tkt_win))
            .filter(F.col("rn") == 1)
            .select(
                F.trim(F.col("ticket_id")).alias("ticket_id"),
                F.trim(F.col("customer_id")).alias("customer_id"),
                F.to_date(F.col("created_date")).alias("created_date"),
                F.lower(F.trim(F.col("category"))).alias("category"),
                F.lower(F.trim(F.col("priority"))).alias("priority"),
                F.lower(F.trim(F.col("status"))).alias("status"),
                F.col("resolution_hours").cast("double").alias("resolution_hours"),
                F.col("csat_score").cast("double").alias("csat_score"),
                F.to_timestamp(F.col("updated_at")).alias("updated_at"),
            )
        )
        tkt_out = _write_clean_parquet(silver_tkt, silver_root / "support_tickets")
        dur = time.perf_counter() - t0
        stats["support_tickets"] = {"rows_in": tkt_in, "rows_out": tkt_out, "duration_sec": round(dur, 4)}
        if warehouse_path:
            record_stage_run(
                warehouse_path,
                run_id=run_id,
                batch_date=batch_date,
                stage="silver_transform",
                dataset="support_tickets",
                status="SUCCESS",
                rows_in=tkt_in,
                rows_out=tkt_out,
                duration_sec=dur,
                engine="pyspark",
            )
    finally:
        spark.stop()

    log_event(logger, "Completed PySpark Silver transformation", run_id=run_id, batch_date=batch_date, stats=stats)
    return stats
