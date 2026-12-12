"""Build transient signed updates in Spark and send compact, pre-aggregated rows to the driver.

Output rows (one schema for every family):
  value_cell    cell, added/removed   Count-Min counter deltas for value frequencies
  value         key, added/removed    per-key value deltas (only when no value sketch is given)
  multiplicity  key, added/removed    (cls, p, k) deltas
  membership    key, added/removed, bins_added, bins_removed
                packed (register, rank) bins of one HLL group; with no deletion sketch (s1)
                bins_added holds the highest added rank per register
  hll_cell      cell, added/removed   deletion Count-Min counter deltas (s2 only)
"""

from contextlib import contextmanager

import pandas as pd
from pyspark.sql import DataFrame, functions as F

from .contracts import TouchedSlice
from .count_min import cell_indices
from .hll_sketches import RANK_BITS, encode_bin, register_and_rank
from .memberships import VALUE_COLUMNS, class_memberships, resolved_value_types


def packed_bin(precision: int):
    @F.pandas_udf("int")
    def find_bin(subjects: pd.Series) -> pd.Series:
        return subjects.map(lambda s: encode_bin(*register_and_rank(s, precision)))

    return find_bin


def _value_cells(width: int, depth: int, seed: int):
    @F.pandas_udf("array<int>")
    def cells(keys: pd.Series) -> pd.Series:
        return keys.map(lambda key: cell_indices(list(key), width, depth, seed))

    return cells


def _bin_cells(width: int, depth: int, seed: int):
    mask = (1 << RANK_BITS) - 1

    @F.pandas_udf("array<int>")
    def cells(keys: pd.Series, bins: pd.Series) -> pd.Series:
        return pd.Series([cell_indices([list(key), int(b) >> RANK_BITS, int(b) & mask], width, depth, seed)
                          for key, b in zip(keys, bins)])

    return cells


def _keep(frame: DataFrame, cached: list) -> DataFrame:
    """Materialize frame once; sketch_deltas unpersists it after the delta query."""
    frame = frame.persist()
    frame.count()
    cached.append(frame)
    return frame


def _contributions(slice_data: TouchedSlice, sign: int, cached: list) -> dict[str, DataFrame]:
    # Materialize each input once, so the branches below don't rescan and broadcast entity_types together.
    def keep(frame):
        return _keep(frame, cached)

    data = keep(slice_data.data_df.select("s", "p", *VALUE_COLUMNS).distinct())
    types = keep(slice_data.types_df)
    obj_types = keep(slice_data.obj_types_df)
    classes = keep(class_memberships(types, data))
    class_values = data.join(classes, "s")
    per_subject = (
        data.groupBy("s", "p").count()
        .withColumn("k", F.col("count").cast("string"))
        .join(classes, "s")
    )
    constraints = resolved_value_types(data, obj_types).join(classes, "s")

    def rows(frame, columns, membership=False):
        picked = [F.array(*columns).alias("key"), F.lit(sign).alias("contribution")]
        return frame.select(*picked, F.col("s").alias("subject")) if membership else frame.select(*picked)

    return {
        "membership": rows(classes, ("cls",), True)
        .unionByName(rows(per_subject, ("cls", "p"), True))
        .unionByName(rows(constraints, ("cls", "p", "vtype"), True)),
        "multiplicity": rows(per_subject, ("cls", "p", "k")),
        "value": rows(class_values, ("cls", "p", *VALUE_COLUMNS)),
    }


@contextmanager
def sketch_deltas(before: TouchedSlice, after: TouchedSlice, precision: int, value_cms=None, deletion_cms=None):
    """Yield the delta rows; value_cms / deletion_cms are the driver sketches whose cells Spark aggregates."""
    cached = []
    try:
        yield _deltas(before, after, precision, value_cms, deletion_cms, cached)
    finally:
        for frame in cached:
            frame.unpersist()


def _out(frame: DataFrame, family: str, key=None, cell=None, bins_added=None, bins_removed=None) -> DataFrame:
    return frame.select(
        F.lit(family).alias("family"),
        (key if key is not None else F.lit(None).cast("array<string>")).alias("key"),
        (cell if cell is not None else F.lit(None).cast("int")).alias("cell"),
        F.col("added").cast("long").alias("added"),
        F.col("removed").cast("long").alias("removed"),
        (bins_added if bins_added is not None else F.lit(None).cast("array<int>")).alias("bins_added"),
        (bins_removed if bins_removed is not None else F.lit(None).cast("array<int>")).alias("bins_removed"),
    )


def _split(delta):
    return F.greatest(delta, F.lit(0)).alias("added"), F.greatest(-delta, F.lit(0)).alias("removed")


def _deltas(before, after, precision, value_cms, deletion_cms, cached) -> DataFrame:
    old, new = _contributions(before, -1, cached), _contributions(after, 1, cached)
    both = {family: old[family].unionByName(new[family]) for family in old}

    def per_key(family):
        return (both[family].groupBy("key").agg(F.sum("contribution").alias("delta"))
                .filter(F.col("delta") != 0))

    multiplicity = _out(per_key("multiplicity").select("key", *_split(F.col("delta"))), "multiplicity", F.col("key"))
    values = per_key("value")
    if value_cms is None:
        values = _out(values.select("key", *_split(F.col("delta"))), "value", F.col("key"))
    else:
        cells = _value_cells(value_cms.width, value_cms.depth, value_cms.seed)
        values = (values.select(F.explode(cells("key")).alias("cell"), "delta")
                  .groupBy("cell").agg(F.sum("delta").alias("delta")).filter(F.col("delta") != 0))
        values = _out(values.select("cell", *_split(F.col("delta"))), "value_cell", cell=F.col("cell"))

    # Memberships cancel by subject before hashing; both signs stay so epoch_merge sees every dirty group.
    subjects = (both["membership"].groupBy("key", "subject").agg(F.sum("contribution").alias("delta"))
                .filter(F.col("delta") != 0))
    bins = (subjects.select("key", packed_bin(precision)("subject").alias("bin"), *_split(F.col("delta")))
            .groupBy("key", "bin").agg(F.sum("added").alias("added"), F.sum("removed").alias("removed")))
    if deletion_cms is None:
        top = (bins.groupBy("key", F.shiftright("bin", RANK_BITS).alias("register"))
               .agg(F.max(F.when(F.col("added") > 0, F.col("bin"))).alias("top"),
                    F.sum("added").alias("added"), F.sum("removed").alias("removed"))
               .groupBy("key").agg(F.collect_list("top").alias("bins_added"),
                                   F.sum("added").alias("added"), F.sum("removed").alias("removed")))
        groups = _out(top, "membership", F.col("key"), bins_added=F.col("bins_added"))
        return multiplicity.unionByName(values).unionByName(groups)

    # groups and hll_cells both read bins; Spark does not reuse the shuffle, so it would rerun the membership pipeline.
    bins = _keep(bins, cached)
    groups = bins.groupBy("key").agg(
        F.collect_list(F.when(F.col("added") > 0, F.col("bin"))).alias("bins_added"),
        F.collect_list(F.when(F.col("removed") > 0, F.col("bin"))).alias("bins_removed"),
        F.sum("added").alias("added"), F.sum("removed").alias("removed"),
    )
    groups = _out(groups, "membership", F.col("key"), bins_added=F.col("bins_added"),
                  bins_removed=F.col("bins_removed"))
    cells = _bin_cells(deletion_cms.width, deletion_cms.depth, deletion_cms.seed)
    hll_cells = (bins.select(F.explode(cells("key", "bin")).alias("cell"), (F.col("added") - F.col("removed")).alias("delta"))
                 .groupBy("cell").agg(F.sum("delta").alias("delta")).filter(F.col("delta") != 0))
    hll_cells = _out(hll_cells.select("cell", *_split(F.col("delta"))), "hll_cell", cell=F.col("cell"))
    return multiplicity.unionByName(values).unionByName(groups).unionByName(hll_cells)
