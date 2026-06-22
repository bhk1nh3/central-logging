"""
MTBF Job (Production - Spark Based)

Calculates MTBF (Mean Time Between Failures) for Databricks jobs.
"""

from databricks.sdk import WorkspaceClient
from datetime import datetime,timedelta
import pandas as pd
import re
from pyspark.sql import functions as F
from delta.tables import DeltaTable


from pipeline_monitor_scripts.logging_setup import setup_logging
from pipeline_monitor_scripts.common_functions import load_config, get_output_table_name

logger = setup_logging()
client = WorkspaceClient()
# -------------------------------------------------
# RUN_AS FILTER
# -------------------------------------------------

RUN_AS_FILTER = "asp3rt@bosch.com"
# RUN_AS_FILTER = None


# -------------------------------------------------
# CREATE TABLE
# -------------------------------------------------
def create_mtbf_tables(
    failure_history_table,
    daily_table,
    weekly_table,
    monthly_table
):

    spark.sql(f"""
    CREATE TABLE IF NOT EXISTS {failure_history_table}
    (
        pipeline_name STRING,
        run_id STRING,
        task_name STRING,
        status STRING,
        failure_start_time TIMESTAMP,
        failure_end_time TIMESTAMP,
        failure_reason STRING,
        deployment_reason STRING,
        detailed_failure_reason STRING,
        run_page_url STRING
    )
    USING DELTA
    """)

    spark.sql(f"""
    CREATE TABLE IF NOT EXISTS {daily_table}
    (
        day DATE,
        pipeline_name STRING,
        task_name STRING,
        downtime_seconds DOUBLE,
        failure_count INT,
        failure_reason STRING,
        deployment_reason STRING,
        detailed_failure_reason STRING,
        operating_hours DOUBLE,
        downtime_hours DOUBLE,
        mtbf_hours DOUBLE
    )
    USING DELTA
    """)

    spark.sql(f"""
    CREATE TABLE IF NOT EXISTS {weekly_table}
    (
        pipeline_name STRING,
        task_name STRING,
        day DATE,
        failure_count INT,
        failure_reason STRING,
        deployment_reason STRING,
        detailed_failure_reason STRING,
        operating_hours DOUBLE,
        mtbf_hours DOUBLE,
        year BIGINT,
        cw BIGINT,
        cw_label STRING,
        cw_sort BIGINT
    )
    USING DELTA
    """)

    spark.sql(f"""
    CREATE TABLE IF NOT EXISTS {monthly_table}
    (
        pipeline_name STRING,
        task_name STRING,
        day DATE,
        failure_count INT,
        failure_reason STRING,
        deployment_reason STRING,
        detailed_failure_reason STRING,
        days_in_month BIGINT,
        operating_hours DOUBLE,
        mtbf_hours DOUBLE
    )
    USING DELTA
    """)


    logger.info("MTBF tables created successfully")


def upsert_table(spark_df, table_name, merge_keys):
    delta_table = DeltaTable.forName(spark, table_name)
    merge_condition = " AND ".join(
        [f"existing.{k}=new.{k}" for k in merge_keys]
    )

    (
        delta_table.alias("existing").merge( spark_df.alias("new"),merge_condition)
        .whenMatchedUpdateAll()
        .whenNotMatchedInsertAll()
        .execute()
    )

def get_deployment_failure_reason(
        deployment_alerts_table,
        job_id
):
    try:

        row = (
            spark.table(deployment_alerts_table)
            .filter(F.col("job_id") == str(job_id))
            .orderBy(F.col("action_name").desc())
            .select(
                "action_name",
                "event_time",
                "run_by"
            )
            .limit(1)
            .collect()
        )

        if row:

            return (
                f"Deployment Event: "
                f"{row[0]['action_name']} | "
                f"{row[0]['event_time']} | "
                f"{row[0]['run_by']}"
            )

    except Exception as e:
        logger.warning(
            f"Deployment lookup failed: {e}"
        )

    return ""
# -------------------------------------------------
# HELPER: GET LAST PROCESSED TIMESTAMP
# -------------------------------------------------

def get_last_processed_time(failure_history_table):
    try:
        last_ts = spark.sql(
            f"""
            SELECT MAX(failure_start_time) AS last_ts
            FROM  {failure_history_table}
            """
        ).collect()[0]["last_ts"]
        if last_ts:
            return last_ts - timedelta(days=2)
    except Exception:
        pass
    return datetime(2000, 1, 1)


# -------------------------------------------------
# HELPER: FETCH DETAILED FAILURE REASON FROM OUTPUT LOGS
# -------------------------------------------------

def get_detailed_failure_reason(client,run_id, task_key):
    try:
        output      = client.jobs.get_run_output(run_id=run_id, task_key=task_key)
        error_trace = getattr(output, "error_trace", None)
        error       = getattr(output, "error", None)
        if error_trace:
            return str(error_trace)[:2000]
        if error:
            return str(error)[:2000]
    except Exception:
        pass
    return ""

# -------------------------------------------------
# HELPER: AGGREGATE REASONS WITH DATE PREFIX
# Shows every failure reason with its date, e.g.:
# "2026-03-28: Run cancelled by user | 2026-03-29: Out of memory"
# -------------------------------------------------

def agg_reasons_with_date(df_source, reason_col, date_col):
    def _agg(x):
        dates   = df_source.loc[x.index, date_col].dt.strftime("%Y-%m-%d")
        reasons = x.values
        parts   = [f"{d}: {r}" for d, r in zip(dates, reasons) if r]
        return " | ".join(parts)
    return _agg


def process_mtbf(client,failure_history_table,deployment_alerts_table,daily_table,weekly_table,monthly_table,last_processed):
    all_jobs = [job for job in client.jobs.list() if job.settings]
    if RUN_AS_FILTER:
        filtered_jobs = []
        for job in all_jobs:
            run_as      = getattr(job.settings, "run_as", None)
            run_as_user = (
                getattr(run_as, "user_name", None)
                or getattr(run_as, "service_principal_name", None)
            )
            creator = getattr(job, "creator_user_name", None)
            if (
                (run_as_user and RUN_AS_FILTER.lower() in run_as_user.lower())
                or
                (creator and RUN_AS_FILTER.lower() in creator.lower())
            ):
                filtered_jobs.append(job)
        all_jobs = filtered_jobs

    # -------------------------------------------------
    # EXCLUDE CLEANUP JOBS
    # -------------------------------------------------

    final_jobs = []
    print("\n Jobs after filtering:\n")
    for job in all_jobs:
        job_name = job.settings.name
        if "cleanup" in job_name.lower():
            print(f" Skipped job (cleanup): {job_name}")
            continue
        final_jobs.append(job)
        print(f"  → {job_name}")

    all_jobs = final_jobs
    print(f"\n Total jobs after all filters: {len(all_jobs)}")

    # -------------------------------------------------
    # FETCH RUNS + FAILURES (paginated — 26 per page)
    # -------------------------------------------------

    records = []

    for job in all_jobs:
        job_name = job.settings.name

        runs = []
        offset = 0
        while True:
            page = list(
                client.jobs.list_runs(
                    job_id=job.job_id,
                    limit=26,
                    offset=offset,
                    start_time_from=int(last_processed.timestamp() * 1000)
                )
            )
            if not page:
                break
            runs.extend(page)
            if len(page) < 26:
                break
            offset += 26

        print(f"  {job_name}: {len(runs)} runs fetched")

        for run in runs:
            try:
                run_detail = client.jobs.get_run(run_id=run.run_id)
            except Exception:
                continue

            if run_detail.tasks:
                for task in run_detail.tasks:

                    state  = getattr(task, "state", None)
                    result = getattr(state, "result_state", None)

                    if result and result.value in ["FAILED", "CANCELED"]:

                        failure_reason          = getattr(state, "state_message", None) or ""
                        deployment_reason = get_deployment_failure_reason(
                            deployment_alerts_table,
                            job.job_id
                        )

                        if deployment_reason:

                            failure_reason = (
                                f"{failure_reason} | "
                                f"{deployment_reason}"
                            )
                        detailed_failure_reason = get_detailed_failure_reason(client,
                            run_id=run.run_id,
                            task_key=task.task_key
                        )

                        records.append({
                            "pipeline_name":           job_name,
                            "run_id":                  run.run_id,
                            "task_name":               task.task_key,
                            "status":                  result.value,
                            "failure_start_time":      datetime.fromtimestamp(task.start_time / 1000),
                            "failure_end_time":        datetime.fromtimestamp(task.end_time   / 1000),
                            "failure_reason":          failure_reason,
                            "deployment_reason": deployment_reason,
                            "detailed_failure_reason": detailed_failure_reason,
                            "run_page_url":            run_detail.run_page_url
                        })

        # -------------------------------------------------
    # CREATE DATAFRAME
    # -------------------------------------------------

    df = pd.DataFrame(records)

    if df.empty:
        print("  No new failures found since last run. Historical data is preserved.")

    else:
        df["failure_start_time"] = pd.to_datetime(df["failure_start_time"])
        df["failure_end_time"]   = pd.to_datetime(df["failure_end_time"])

        df = df.sort_values(
            ["pipeline_name", "task_name", "failure_start_time"]
        ).reset_index(drop=True)

        # Force string type so Spark never drops these columns even when all values are empty
        df["failure_reason"]           = df["failure_reason"].fillna("").astype(str)
        df["detailed_failure_reason"]  = df["detailed_failure_reason"].fillna("").astype(str)

        # -------------------------------------------------
        # SAVE RAW FAILURES
        # -------------------------------------------------

        upsert_table(spark.createDataFrame(df),failure_history_table,merge_keys=["run_id", "task_name"]))

        # -------------------------------------------------
        # RELOAD FULL FAILURE HISTORY FOR MTBF COMPUTATION
        # -------------------------------------------------

        print(" Reloading full failure history for MTBF computation...")
        df_full = spark.table(failure_history_table).toPandas()

        if "deployment_reason" not in df_full.columns:
            df_full["deployment_reason"] = ""

        df_full["deployment_reason"] = (
            df_full["deployment_reason"]
            .fillna("")
            .astype(str)
        )

        df_full["failure_start_time"] = pd.to_datetime(df_full["failure_start_time"])
        df_full["failure_end_time"]   = pd.to_datetime(df_full["failure_end_time"])

        # Safety check — ensure columns exist after reload
        if "failure_reason" not in df_full.columns:
            df_full["failure_reason"] = ""
        if "detailed_failure_reason" not in df_full.columns:
            df_full["detailed_failure_reason"] = ""

        df_full["failure_reason"]          = df_full["failure_reason"].fillna("").astype(str)
        df_full["detailed_failure_reason"] = df_full["detailed_failure_reason"].fillna("").astype(str)

        df_full = df_full.sort_values(
            ["pipeline_name", "task_name", "failure_start_time"]
        ).reset_index(drop=True)

        df_full["next_failure_start_time"] = (
            df_full.groupby(["pipeline_name", "task_name"])["failure_start_time"]
            .shift(-1)
        )

        # -------------------------------------------------
        # FAILURE REASONS AGGREGATED PER DAY
        # Each failure shown with its date:
        # "2026-03-28: Run cancelled by user | 2026-03-29: Run cancelled by user"
        # -------------------------------------------------

        failure_reasons_daily = (
            df_full.assign(day=df_full["failure_end_time"].dt.floor("D"))
            .groupby(["pipeline_name", "task_name", "day"])
            .agg(
                failure_count=("failure_reason", "count"),
                failure_reason=(
                    "failure_reason",
                    agg_reasons_with_date(df_full, "failure_reason", "failure_end_time")
                ),
                deployment_reason=(
                    "deployment_reason",
                    agg_reasons_with_date(
                        df_full,
                        "deployment_reason",
                        "failure_end_time"
                    )
                ),
                detailed_failure_reason=(
                    "detailed_failure_reason",
                    agg_reasons_with_date(df_full, "detailed_failure_reason", "failure_end_time")
                )
            )
            .reset_index()
        )

        # -------------------------------------------------
        # SPLIT DOWNTIME
        # -------------------------------------------------

        downtime_records = []

        for _, row in df_full.iterrows():
            gap_start = row["failure_end_time"]
            gap_end   = row["next_failure_start_time"]

            if pd.isna(gap_end):
                continue

            current = gap_start

            while current < gap_end:
                day_start   = current.floor("D")
                day_end     = day_start + pd.Timedelta(days=1)
                segment_end = min(day_end, gap_end)
                seconds     = (segment_end - current).total_seconds()

                downtime_records.append({
                    "pipeline_name":    row["pipeline_name"],
                    "task_name":        row["task_name"],
                    "day":              day_start,
                    "downtime_seconds": seconds
                })

                current = segment_end

        downtime_df = pd.DataFrame(downtime_records)

        # DAILY DOWNTIME
        daily = (
            downtime_df
            .groupby(["pipeline_name", "task_name", "day"])["downtime_seconds"]
            .sum()
            .reset_index()
        )

        # CALENDAR (full history from first failure to today)
        start_day = df_full["failure_end_time"].min().floor("D")
        end_day   = pd.Timestamp.now().floor("D")

        calendar = pd.DataFrame({
            "day": pd.date_range(start=start_day, end=end_day)
        })

        pipelines_tasks = df_full[["pipeline_name", "task_name"]].drop_duplicates()

        full_records = []

        for _, row in pipelines_tasks.iterrows():
            p = row["pipeline_name"]
            t = row["task_name"]

            temp   = daily[(daily["pipeline_name"] == p) & (daily["task_name"] == t)]
            merged = calendar.merge(temp, on="day", how="left")

            merged["pipeline_name"] = p
            merged["task_name"]     = t

            merged = merged.merge(
                failure_reasons_daily[
                    (failure_reasons_daily["pipeline_name"] == p) &
                    (failure_reasons_daily["task_name"] == t)
                ][["day", "failure_count", "failure_reason", "deployment_reason", "detailed_failure_reason"]],
                on="day",
                how="left"
            )

            merged["downtime_seconds"]        = merged["downtime_seconds"].fillna(0)
            merged["failure_count"]           = merged["failure_count"].fillna(0)
            merged["failure_reason"]          = merged["failure_reason"].fillna("")
            merged["deployment_reason"]       =  merged["deployment_reason"].fillna("")
            merged["detailed_failure_reason"] = merged["detailed_failure_reason"].fillna("")

            merged["operating_hours"] = 24
            merged["downtime_hours"]  = (merged["downtime_seconds"] / 3600).round(2)
            merged["mtbf_hours"]      = (24 / (merged["failure_count"] + 1)).round(2)

            full_records.append(merged)

        daily_task_df = pd.concat(full_records)

        # -------------------------------------------------
        # WEEKLY MTBF (with all failure reasons per week)
        # -------------------------------------------------

        weekly_mtbf = (
            daily_task_df
            .groupby(["pipeline_name", "task_name", pd.Grouper(key="day", freq="W")])
            .agg(
                failure_count=("failure_count", "sum"),
                failure_reason=(
                    "failure_reason",
                    lambda x: " | ".join([v for v in x if v])
                ),
                deployment_reason=(
                    "deployment_reason",
                    lambda x: " | ".join([v for v in x if v])
                ),
                detailed_failure_reason=(
                    "detailed_failure_reason",
                    lambda x: " | ".join([v for v in x if v])
                )
            )
            .reset_index()
        )

        weekly_mtbf["operating_hours"] = 168
        weekly_mtbf["mtbf_hours"]      = (168 / (weekly_mtbf["failure_count"] + 1)).round(2)

        iso = weekly_mtbf["day"].dt.isocalendar()
        weekly_mtbf["year"]     = iso.year.astype("int64")
        weekly_mtbf["cw"]       = iso.week.astype("int64")
        weekly_mtbf["cw_label"] = (
            weekly_mtbf["year"].astype(str) + "-CW" +
            weekly_mtbf["cw"].astype(str).str.zfill(2)
        )
        weekly_mtbf["cw_sort"]  = weekly_mtbf["year"] * 100 + weekly_mtbf["cw"]

        # -------------------------------------------------
        # MONTHLY MTBF (with all failure reasons per month)
        # -------------------------------------------------

        monthly_mtbf = (
            daily_task_df
            .groupby(["pipeline_name", "task_name", pd.Grouper(key="day", freq="M")])
            .agg(
                failure_count=("failure_count", "sum"),
                failure_reason=(
                    "failure_reason",
                    lambda x: " | ".join([v for v in x if v])
                ),
                deployment_reason=(
                    "deployment_reason",
                    lambda x: " | ".join([v for v in x if v])
                ),
                detailed_failure_reason=(
                    "detailed_failure_reason",
                    lambda x: " | ".join([v for v in x if v])
                )
            )
            .reset_index()
        )

        monthly_mtbf["days_in_month"]   = monthly_mtbf["day"].dt.days_in_month.astype("int64")
        monthly_mtbf["operating_hours"] = monthly_mtbf["days_in_month"] * 24
        monthly_mtbf["mtbf_hours"]      = (
            monthly_mtbf["operating_hours"] / (monthly_mtbf["failure_count"] + 1)
        ).round(2)

        # -------------------------------------------------
        # UPSERT ALL TABLES
        # -------------------------------------------------

        upsert_table(
            spark.createDataFrame(daily_task_df),
            daily_table,
            ["pipeline_name","task_name","day"]
        )

        upsert_table(
            spark.createDataFrame(weekly_mtbf),
            weekly_table,
            ["pipeline_name","task_name","cw_label"]
        )

        upsert_table(
            spark.createDataFrame(monthly_mtbf),
            monthly_table,
            ["pipeline_name","task_name","day"]
        )


        print(" All tables updated — historical data preserved.")

        display(spark.table("bmlpdp_x_me_emea_d.x_ops_raw_structured.all_daily_mtbf_logic"))
        display(spark.table("bmlpdp_x_me_emea_d.x_ops_raw_structured.all_weekly_mtbf_logic"))
        display(spark.table("bmlpdp_x_me_emea_d.x_ops_raw_structured.all_monthly_mtbf_logic"))
# -------------------------------------------------
# MAIN
# -------------------------------------------------
def main():
    """
    Main execution flow.
    """

    logger.info("Starting MTBF job")
    client = WorkspaceClient()

    config = load_config("table_topic_config.yml")

    failure_history_table = get_output_table_name(config,"mtbf_failure_history_table")
    last_processed = get_last_processed_time(failure_history_table)

    deployment_alerts_table = get_output_table_name(config,"deployment_alerts_table")

    daily_table = get_output_table_name(config, "daily_mtbf_table")
    weekly_table = get_output_table_name(config, "weekly_mtbf_table")
    monthly_table = get_output_table_name(config, "monthly_mtbf_table")
    create_mtbf_tables(failure_history_table,daily_table,weekly_table,monthly_table)

    """
    MTBF Job (Production - Spark Based)

    Calculates MTBF (Mean Time Between Failures) for Databricks jobs.
    """

    from databricks.sdk import WorkspaceClient
    from datetime import datetime,timedelta
    import pandas as pd
    import re
    from pyspark.sql import functions as F
    from delta.tables import DeltaTable


    from pipeline_monitor_scripts.logging_setup import setup_logging
    from pipeline_monitor_scripts.common_functions import load_config, get_output_table_name

    logger = setup_logging()
    client = WorkspaceClient()
    # -------------------------------------------------
    # RUN_AS FILTER
    # -------------------------------------------------

    RUN_AS_FILTER = "asp3rt@bosch.com"
    # RUN_AS_FILTER = None


    # -------------------------------------------------
    # CREATE TABLE
    # -------------------------------------------------
    def create_mtbf_tables(
        failure_history_table,
        daily_table,
        weekly_table,
        monthly_table
    ):

        spark.sql(f"""
        CREATE TABLE IF NOT EXISTS {failure_history_table}
        (
            pipeline_name STRING,
            run_id STRING,
            task_name STRING,
            status STRING,
            failure_start_time TIMESTAMP,
            failure_end_time TIMESTAMP,
            failure_reason STRING,
            deployment_reason STRING,
            detailed_failure_reason STRING,
            run_page_url STRING
        )
        USING DELTA
        """)

        spark.sql(f"""
        CREATE TABLE IF NOT EXISTS {daily_table}
        (
            day DATE,
            pipeline_name STRING,
            task_name STRING,
            downtime_seconds DOUBLE,
            failure_count INT,
            failure_reason STRING,
            deployment_reason STRING,
            detailed_failure_reason STRING,
            operating_hours DOUBLE,
            downtime_hours DOUBLE,
            mtbf_hours DOUBLE
        )
        USING DELTA
        """)

        spark.sql(f"""
        CREATE TABLE IF NOT EXISTS {weekly_table}
        (
            pipeline_name STRING,
            task_name STRING,
            day DATE,
            failure_count INT,
            failure_reason STRING,
            deployment_reason STRING,
            detailed_failure_reason STRING,
            operating_hours DOUBLE,
            mtbf_hours DOUBLE,
            year BIGINT,
            cw BIGINT,
            cw_label STRING,
            cw_sort BIGINT
        )
        USING DELTA
        """)

        spark.sql(f"""
        CREATE TABLE IF NOT EXISTS {monthly_table}
        (
            pipeline_name STRING,
            task_name STRING,
            day DATE,
            failure_count INT,
            failure_reason STRING,
            deployment_reason STRING,
            detailed_failure_reason STRING,
            days_in_month BIGINT,
            operating_hours DOUBLE,
            mtbf_hours DOUBLE
        )
        USING DELTA
        """)


        logger.info("MTBF tables created successfully")


    def upsert_table(spark_df, table_name, merge_keys):
        delta_table = DeltaTable.forName(spark, table_name)
        merge_condition = " AND ".join(
            [f"existing.{k}=new.{k}" for k in merge_keys]
        )

        (
            delta_table.alias("existing").merge( spark_df.alias("new"),merge_condition)
            .whenMatchedUpdateAll()
            .whenNotMatchedInsertAll()
            .execute()
        )

    def get_deployment_failure_reason(
            deployment_alerts_table,
            job_id
    ):
        try:

            row = (
                spark.table(deployment_alerts_table)
                .filter(F.col("job_id") == str(job_id))
                .orderBy(F.col("action_name").desc())
                .select(
                    "action_name",
                    "event_time",
                    "run_by"
                )
                .limit(1)
                .collect()
            )

            if row:

                return (
                    f"Deployment Event: "
                    f"{row[0]['action_name']} | "
                    f"{row[0]['event_time']} | "
                    f"{row[0]['run_by']}"
                )

        except Exception as e:
            logger.warning(
                f"Deployment lookup failed: {e}"
            )

        return ""
    # -------------------------------------------------
    # HELPER: GET LAST PROCESSED TIMESTAMP
    # -------------------------------------------------

    def get_last_processed_time(failure_history_table):
        try:
            last_ts = spark.sql(
                f"""
                SELECT MAX(failure_start_time) AS last_ts
                FROM  {failure_history_table}
                """
            ).collect()[0]["last_ts"]
            if last_ts:
                return last_ts - timedelta(days=2)
        except Exception:
            pass
        return datetime(2000, 1, 1)


    # -------------------------------------------------
    # HELPER: FETCH DETAILED FAILURE REASON FROM OUTPUT LOGS
    # -------------------------------------------------

    def get_detailed_failure_reason(client,run_id, task_key):
        try:
            output      = client.jobs.get_run_output(run_id=run_id, task_key=task_key)
            error_trace = getattr(output, "error_trace", None)
            error       = getattr(output, "error", None)
            if error_trace:
                return str(error_trace)[:2000]
            if error:
                return str(error)[:2000]
        except Exception:
            pass
        return ""

    # -------------------------------------------------
    # HELPER: AGGREGATE REASONS WITH DATE PREFIX
    # Shows every failure reason with its date, e.g.:
    # "2026-03-28: Run cancelled by user | 2026-03-29: Out of memory"
    # -------------------------------------------------

    def agg_reasons_with_date(df_source, reason_col, date_col):
        def _agg(x):
            dates   = df_source.loc[x.index, date_col].dt.strftime("%Y-%m-%d")
            reasons = x.values
            parts   = [f"{d}: {r}" for d, r in zip(dates, reasons) if r]
            return " | ".join(parts)
        return _agg


    def process_mtbf(client,failure_history_table,deployment_alerts_table,daily_table,weekly_table,monthly_table,last_processed):
        all_jobs = [job for job in client.jobs.list() if job.settings]
        if RUN_AS_FILTER:
            filtered_jobs = []
            for job in all_jobs:
                run_as      = getattr(job.settings, "run_as", None)
                run_as_user = (
                    getattr(run_as, "user_name", None)
                    or getattr(run_as, "service_principal_name", None)
                )
                creator = getattr(job, "creator_user_name", None)
                if (
                    (run_as_user and RUN_AS_FILTER.lower() in run_as_user.lower())
                    or
                    (creator and RUN_AS_FILTER.lower() in creator.lower())
                ):
                    filtered_jobs.append(job)
            all_jobs = filtered_jobs

        # -------------------------------------------------
        # EXCLUDE CLEANUP JOBS
        # -------------------------------------------------

        final_jobs = []
        print("\n Jobs after filtering:\n")
        for job in all_jobs:
            job_name = job.settings.name
            if "cleanup" in job_name.lower():
                print(f" Skipped job (cleanup): {job_name}")
                continue
            final_jobs.append(job)
            print(f"  → {job_name}")

        all_jobs = final_jobs
        print(f"\n Total jobs after all filters: {len(all_jobs)}")

        # -------------------------------------------------
        # FETCH RUNS + FAILURES (paginated — 26 per page)
        # -------------------------------------------------

        records = []

        for job in all_jobs:
            job_name = job.settings.name

            runs = []
            offset = 0
            while True:
                page = list(
                    client.jobs.list_runs(
                        job_id=job.job_id,
                        limit=26,
                        offset=offset,
                        start_time_from=int(last_processed.timestamp() * 1000)
                    )
                )
                if not page:
                    break
                runs.extend(page)
                if len(page) < 26:
                    break
                offset += 26

            print(f"  {job_name}: {len(runs)} runs fetched")

            for run in runs:
                try:
                    run_detail = client.jobs.get_run(run_id=run.run_id)
                except Exception:
                    continue

                if run_detail.tasks:
                    for task in run_detail.tasks:

                        state  = getattr(task, "state", None)
                        result = getattr(state, "result_state", None)

                        if result and result.value in ["FAILED", "CANCELED"]:

                            failure_reason          = getattr(state, "state_message", None) or ""
                            deployment_reason = get_deployment_failure_reason(
                                deployment_alerts_table,
                                job.job_id
                            )

                            if deployment_reason:

                                failure_reason = (
                                    f"{failure_reason} | "
                                    f"{deployment_reason}"
                                )
                            detailed_failure_reason = get_detailed_failure_reason(client,
                                run_id=run.run_id,
                                task_key=task.task_key
                            )

                            records.append({
                                "pipeline_name":           job_name,
                                "run_id":                  run.run_id,
                                "task_name":               task.task_key,
                                "status":                  result.value,
                                "failure_start_time":      datetime.fromtimestamp(task.start_time / 1000),
                                "failure_end_time":        datetime.fromtimestamp(task.end_time   / 1000),
                                "failure_reason":          failure_reason,
                                "deployment_reason": deployment_reason,
                                "detailed_failure_reason": detailed_failure_reason,
                                "run_page_url":            run_detail.run_page_url
                            })

            # -------------------------------------------------
        # CREATE DATAFRAME
        # -------------------------------------------------

        df = pd.DataFrame(records)

        if df.empty:
            print("  No new failures found since last run. Historical data is preserved.")

        else:
            df["failure_start_time"] = pd.to_datetime(df["failure_start_time"])
            df["failure_end_time"]   = pd.to_datetime(df["failure_end_time"])

            df = df.sort_values(
                ["pipeline_name", "task_name", "failure_start_time"]
            ).reset_index(drop=True)

            # Force string type so Spark never drops these columns even when all values are empty
            df["failure_reason"]           = df["failure_reason"].fillna("").astype(str)
            df["detailed_failure_reason"]  = df["detailed_failure_reason"].fillna("").astype(str)

            # -------------------------------------------------
            # SAVE RAW FAILURES
            # -------------------------------------------------

            upsert_table(spark.createDataFrame(df),failure_history_table,merge_keys=["run_id", "task_name"]))

            # -------------------------------------------------
            # RELOAD FULL FAILURE HISTORY FOR MTBF COMPUTATION
            # -------------------------------------------------

            print(" Reloading full failure history for MTBF computation...")
            df_full = spark.table(failure_history_table).toPandas()

            if "deployment_reason" not in df_full.columns:
                df_full["deployment_reason"] = ""

            df_full["deployment_reason"] = (
                df_full["deployment_reason"]
                .fillna("")
                .astype(str)
            )

            df_full["failure_start_time"] = pd.to_datetime(df_full["failure_start_time"])
            df_full["failure_end_time"]   = pd.to_datetime(df_full["failure_end_time"])

            # Safety check — ensure columns exist after reload
            if "failure_reason" not in df_full.columns:
                df_full["failure_reason"] = ""
            if "detailed_failure_reason" not in df_full.columns:
                df_full["detailed_failure_reason"] = ""

            df_full["failure_reason"]          = df_full["failure_reason"].fillna("").astype(str)
            df_full["detailed_failure_reason"] = df_full["detailed_failure_reason"].fillna("").astype(str)

            df_full = df_full.sort_values(
                ["pipeline_name", "task_name", "failure_start_time"]
            ).reset_index(drop=True)

            df_full["next_failure_start_time"] = (
                df_full.groupby(["pipeline_name", "task_name"])["failure_start_time"]
                .shift(-1)
            )

            # -------------------------------------------------
            # FAILURE REASONS AGGREGATED PER DAY
            # Each failure shown with its date:
            # "2026-03-28: Run cancelled by user | 2026-03-29: Run cancelled by user"
            # -------------------------------------------------

            failure_reasons_daily = (
                df_full.assign(day=df_full["failure_end_time"].dt.floor("D"))
                .groupby(["pipeline_name", "task_name", "day"])
                .agg(
                    failure_count=("failure_reason", "count"),
                    failure_reason=(
                        "failure_reason",
                        agg_reasons_with_date(df_full, "failure_reason", "failure_end_time")
                    ),
                    deployment_reason=(
                        "deployment_reason",
                        agg_reasons_with_date(
                            df_full,
                            "deployment_reason",
                            "failure_end_time"
                        )
                    ),
                    detailed_failure_reason=(
                        "detailed_failure_reason",
                        agg_reasons_with_date(df_full, "detailed_failure_reason", "failure_end_time")
                    )
                )
                .reset_index()
            )

            # -------------------------------------------------
            # SPLIT DOWNTIME
            # -------------------------------------------------

            downtime_records = []

            for _, row in df_full.iterrows():
                gap_start = row["failure_end_time"]
                gap_end   = row["next_failure_start_time"]

                if pd.isna(gap_end):
                    continue

                current = gap_start

                while current < gap_end:
                    day_start   = current.floor("D")
                    day_end     = day_start + pd.Timedelta(days=1)
                    segment_end = min(day_end, gap_end)
                    seconds     = (segment_end - current).total_seconds()

                    downtime_records.append({
                        "pipeline_name":    row["pipeline_name"],
                        "task_name":        row["task_name"],
                        "day":              day_start,
                        "downtime_seconds": seconds
                    })

                    current = segment_end

            downtime_df = pd.DataFrame(downtime_records)

            # DAILY DOWNTIME
            daily = (
                downtime_df
                .groupby(["pipeline_name", "task_name", "day"])["downtime_seconds"]
                .sum()
                .reset_index()
            )

            # CALENDAR (full history from first failure to today)
            start_day = df_full["failure_end_time"].min().floor("D")
            end_day   = pd.Timestamp.now().floor("D")

            calendar = pd.DataFrame({
                "day": pd.date_range(start=start_day, end=end_day)
            })

            pipelines_tasks = df_full[["pipeline_name", "task_name"]].drop_duplicates()

            full_records = []

            for _, row in pipelines_tasks.iterrows():
                p = row["pipeline_name"]
                t = row["task_name"]

                temp   = daily[(daily["pipeline_name"] == p) & (daily["task_name"] == t)]
                merged = calendar.merge(temp, on="day", how="left")

                merged["pipeline_name"] = p
                merged["task_name"]     = t

                merged = merged.merge(
                    failure_reasons_daily[
                        (failure_reasons_daily["pipeline_name"] == p) &
                        (failure_reasons_daily["task_name"] == t)
                    ][["day", "failure_count", "failure_reason", "deployment_reason", "detailed_failure_reason"]],
                    on="day",
                    how="left"
                )

                merged["downtime_seconds"]        = merged["downtime_seconds"].fillna(0)
                merged["failure_count"]           = merged["failure_count"].fillna(0)
                merged["failure_reason"]          = merged["failure_reason"].fillna("")
                merged["deployment_reason"]       =  merged["deployment_reason"].fillna("")
                merged["detailed_failure_reason"] = merged["detailed_failure_reason"].fillna("")

                merged["operating_hours"] = 24
                merged["downtime_hours"]  = (merged["downtime_seconds"] / 3600).round(2)
                merged["mtbf_hours"]      = (24 / (merged["failure_count"] + 1)).round(2)

                full_records.append(merged)

            daily_task_df = pd.concat(full_records)

            # -------------------------------------------------
            # WEEKLY MTBF (with all failure reasons per week)
            # -------------------------------------------------

            weekly_mtbf = (
                daily_task_df
                .groupby(["pipeline_name", "task_name", pd.Grouper(key="day", freq="W")])
                .agg(
                    failure_count=("failure_count", "sum"),
                    failure_reason=(
                        "failure_reason",
                        lambda x: " | ".join([v for v in x if v])
                    ),
                    deployment_reason=(
                        "deployment_reason",
                        lambda x: " | ".join([v for v in x if v])
                    ),
                    detailed_failure_reason=(
                        "detailed_failure_reason",
                        lambda x: " | ".join([v for v in x if v])
                    )
                )
                .reset_index()
            )

            weekly_mtbf["operating_hours"] = 168
            weekly_mtbf["mtbf_hours"]      = (168 / (weekly_mtbf["failure_count"] + 1)).round(2)

            iso = weekly_mtbf["day"].dt.isocalendar()
            weekly_mtbf["year"]     = iso.year.astype("int64")
            weekly_mtbf["cw"]       = iso.week.astype("int64")
            weekly_mtbf["cw_label"] = (
                weekly_mtbf["year"].astype(str) + "-CW" +
                weekly_mtbf["cw"].astype(str).str.zfill(2)
            )
            weekly_mtbf["cw_sort"]  = weekly_mtbf["year"] * 100 + weekly_mtbf["cw"]

            # -------------------------------------------------
            # MONTHLY MTBF (with all failure reasons per month)
            # -------------------------------------------------

            monthly_mtbf = (
                daily_task_df
                .groupby(["pipeline_name", "task_name", pd.Grouper(key="day", freq="M")])
                .agg(
                    failure_count=("failure_count", "sum"),
                    failure_reason=(
                        "failure_reason",
                        lambda x: " | ".join([v for v in x if v])
                    ),
                    deployment_reason=(
                        "deployment_reason",
                        lambda x: " | ".join([v for v in x if v])
                    ),
                    detailed_failure_reason=(
                        "detailed_failure_reason",
                        lambda x: " | ".join([v for v in x if v])
                    )
                )
                .reset_index()
            )

            monthly_mtbf["days_in_month"]   = monthly_mtbf["day"].dt.days_in_month.astype("int64")
            monthly_mtbf["operating_hours"] = monthly_mtbf["days_in_month"] * 24
            monthly_mtbf["mtbf_hours"]      = (
                monthly_mtbf["operating_hours"] / (monthly_mtbf["failure_count"] + 1)
            ).round(2)

            # -------------------------------------------------
            # UPSERT ALL TABLES
            # -------------------------------------------------

            upsert_table(
                spark.createDataFrame(daily_task_df),
                daily_table,
                ["pipeline_name","task_name","day"]
            )

            upsert_table(
                spark.createDataFrame(weekly_mtbf),
                weekly_table,
                ["pipeline_name","task_name","cw_label"]
            )

            upsert_table(
                spark.createDataFrame(monthly_mtbf),
                monthly_table,
                ["pipeline_name","task_name","day"]
            )


            print(" All tables updated — historical data preserved.")

            display(spark.table("bmlpdp_x_me_emea_d.x_ops_raw_structured.all_daily_mtbf_logic"))
            display(spark.table("bmlpdp_x_me_emea_d.x_ops_raw_structured.all_weekly_mtbf_logic"))
            display(spark.table("bmlpdp_x_me_emea_d.x_ops_raw_structured.all_monthly_mtbf_logic"))
    # -------------------------------------------------
    # MAIN
    # -------------------------------------------------
    def main():
        """
        Main execution flow.
        """

        logger.info("Starting MTBF job")
        client = WorkspaceClient()

        config = load_config("table_topic_config.yml")

        failure_history_table = get_output_table_name(config,"mtbf_failure_history_table")
        last_processed = get_last_processed_time(failure_history_table)

        deployment_alerts_table = get_output_table_name(config,"deployment_alerts_table")

        daily_table = get_output_table_name(config, "daily_mtbf_table")
        weekly_table = get_output_table_name(config, "weekly_mtbf_table")
        monthly_table = get_output_table_name(config, "monthly_mtbf_table")
        create_mtbf_tables(failure_history_table,daily_table,weekly_table,monthly_table)

        process_mtbf(client=client,failure_history_table=failure_history_table,deployment_alerts_table=deployment_alerts_table,daily_table=daily_table,weekly_table=weekly_table,monthly_table=monthly_table,last_processed=last_processed)


        logger.info("MTBF job completed successfully")


if __name__ == "__main__":
    main()