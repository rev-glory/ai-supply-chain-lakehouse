# File: spark_jobs/common/delta_utils.py
# Purpose: MERGE helpers for Silver tables. Implements the guarded update rule.
# Contents: guarded_merge_condition(), merge_into(), create_if_missing().
# Depends on: delta (DeltaTable), pyspark.sql.
# Used by: spark_jobs/silver_*.py.

from delta import DeltaTable


def guarded_merge_condition(target="t", source="s",
                            ingested_col="source_ingested_at",
                            hash_col="source_payload_sha256"):
    """Return the SQL condition that lets a MERGE update a row.

    A row is updated only when the incoming version is not older than the stored one.
    Ties on last_modified are broken by the ingestion time, then the payload hash.

    Args:
        target: Alias of the target table in the MERGE.
        source: Alias of the source rows in the MERGE.
        ingested_col: Column holding the source ingestion time.
        hash_col: Column holding the source payload hash.

    Returns:
        A SQL boolean expression for the WHEN MATCHED condition.
    """
    return (
        f"{source}.last_modified > {target}.last_modified "
        f"OR ({source}.last_modified = {target}.last_modified "
        f"AND ({source}.{ingested_col} > {target}.{ingested_col} "
        f"OR ({source}.{ingested_col} = {target}.{ingested_col} "
        f"AND {source}.{hash_col} >= {target}.{hash_col})))"
    )


def create_if_missing(spark, path, df, partition_by=None):
    """Write df as a new Delta table with Change Data Feed enabled, if the table does not exist.

    Args:
        spark: Active SparkSession.
        path: Table path.
        df: DataFrame used to create the table. Used only when the table is missing.
        partition_by: Optional list of partition column names.

    Returns:
        True if the table was created, False if it already existed.
    """
    if DeltaTable.isDeltaTable(spark, path):
        return False
    writer = (
        df.write.format("delta")
        .option("delta.enableChangeDataFeed", "true")
        .option("delta.deletedFileRetentionDuration", "interval 14 days")
        .option("delta.logRetentionDuration", "interval 14 days")
    )
    if partition_by:
        writer = writer.partitionBy(*partition_by)
    writer.save(path)
    return True


def merge_into(spark, path, source_df, key_cols, *, guarded=True, delete_missing=False):
    """MERGE source_df into the Delta table at path, keyed on key_cols.

    Args:
        spark: Active SparkSession.
        path: Target Delta table path. Must already exist (see create_if_missing).
        source_df: Source rows. For guarded merges, must include last_modified,
            _ingested_at_utc, and _payload_sha256.
        key_cols: List of key column names used in the join.
        guarded: If True, apply guarded_merge_condition to matched rows.
        delete_missing: If True, delete target rows whose key is absent from source_df.
            Only use this when source_df is the complete current state for the scope.

    Returns:
        None. The MERGE is committed to Delta.
    """
    join = " AND ".join(f"t.{k} = s.{k}" for k in key_cols)
    merge = DeltaTable.forPath(spark, path).alias("t").merge(source_df.alias("s"), join)

    if guarded:
        merge = merge.whenMatchedUpdateAll(condition=guarded_merge_condition())
    else:
        merge = merge.whenMatchedUpdateAll()

    merge = merge.whenNotMatchedInsertAll()
    if delete_missing:
        merge = merge.whenNotMatchedBySourceDelete()
    merge.execute()

def merge_scoped(spark, path, source_df, key_cols, scope_df, scope_col):
    """MERGE source_df into path. Delete target rows only when their scope_col value is in scope_df.

    Rows outside the scope are never touched, so an incremental run cannot delete
    edges of children that did not change.

    Args:
        spark: Active SparkSession.
        path: Target Delta table path.
        source_df: Recomputed rows for the scope. Must include key_cols.
        key_cols: Key column names used in the join.
        scope_df: DataFrame with one column, scope_col, listing the in-scope values.
        scope_col: Column name used for scoping, present in target and scope_df.

    Returns:
        None. The MERGE is committed to Delta.
    """
    join = " AND ".join(f"t.{k} = s.{k}" for k in key_cols)
    scope_values = [r[scope_col] for r in scope_df.select(scope_col).distinct().collect()]

    if scope_values:
        quoted = ", ".join("'" + v.replace("'", "''") + "'" for v in scope_values)
        delete_condition = f"t.{scope_col} IN ({quoted})"
    else:
        delete_condition = "1 = 0"

    (
        DeltaTable.forPath(spark, path).alias("t")
        .merge(source_df.alias("s"), join)
        .whenMatchedUpdateAll()
        .whenNotMatchedInsertAll()
        .whenNotMatchedBySourceDelete(condition=delete_condition)
        .execute()
    )

def materialize(spark, df):
    """Collect df and return a new DataFrame over the collected rows.

    Freezes the result so later writes to the tables it was read from
    cannot change it.
    """
    return spark.createDataFrame(df.collect(), df.schema)