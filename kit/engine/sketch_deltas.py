"""Build transient signed updates in Spark before sending compact bins to the driver."""

from contextlib import contextmanager

from pyspark.sql import DataFrame, functions as F

from .contracts import TouchedSlice
from .hll_sketches import register_and_rank
from .memberships import VALUE_COLUMNS, class_memberships, resolved_value_types


def subject_bin(precision: int):
    @F.udf("register int, rank int")
    def find_bin(subject):
        if subject is not None:
            return register_and_rank(subject, precision)

    return find_bin


def _contributions(slice_data: TouchedSlice, sign: int, cached: list) -> DataFrame:
    # Materialize each input once, so the branches below don't rescan and broadcast entity_types together.
    def keep(frame):
        frame = frame.persist()
        frame.count()
        cached.append(frame)
        return frame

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

    def rows(frame, family, columns, membership=False):
        return frame.select(
            F.lit(family).alias("family"),
            F.array(*columns).alias("key"),
            (F.col("s") if membership else F.lit(None).cast("string")).alias("subject"),
            F.lit(sign).alias("contribution"),
        )

    contributions = rows(classes, "membership", ("cls",), membership=True)
    for frame in (
        rows(per_subject, "membership", ("cls", "p"), membership=True),
        rows(constraints, "membership", ("cls", "p", "vtype"), membership=True),
        rows(per_subject, "multiplicity", ("cls", "p", "k")),
        rows(class_values, "value", ("cls", "p", *VALUE_COLUMNS)),
    ):
        contributions = contributions.unionByName(frame)
    return contributions


@contextmanager
def sketch_deltas(before: TouchedSlice, after: TouchedSlice, precision: int):
    cached = []
    try:
        yield _deltas(before, after, precision, cached)
    finally:
        for frame in cached:
            frame.unpersist()


def _deltas(before: TouchedSlice, after: TouchedSlice, precision: int, cached: list) -> DataFrame:
    contributions = _contributions(before, -1, cached).unionByName(_contributions(after, 1, cached))
    # Memberships cancel by subject before hashing. Frequency contributions cancel by key.
    deltas = (
        contributions.groupBy("family", "key", "subject")
        .agg(F.sum("contribution").alias("delta"))
        .filter(F.col("delta") != 0)
    )
    # Preserve both signs in shared bins so epoch_merge sees every dirty group.
    return (
        deltas.withColumn("bin", subject_bin(precision)("subject"))
        .groupBy("family", "key", "bin")
        .agg(
            F.sum(F.greatest("delta", F.lit(0))).alias("added"),
            F.sum(F.greatest(-F.col("delta"), F.lit(0))).alias("removed"),
        )
    )
