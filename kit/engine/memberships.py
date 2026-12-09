"""Spark projections shared by batch deltas and active-group repair."""

from pyspark.sql import DataFrame, functions as F

from shapestream.common import BNODE, IRI_ANY, UNTYPED, XSD_STRING


GROUP_COLUMNS = {
    "class": ("cls",),
    "property": ("cls", "p"),
    "constraint": ("cls", "p", "vtype"),
}
VALUE_COLUMNS = ("o", "okind", "dt", "lang")


def class_memberships(types: DataFrame, data: DataFrame) -> DataFrame:
    types = types.select("s", "cls").distinct()
    untyped = (
        data.select("s").distinct()
        .join(types.select("s"), "s", "left_anti")
        .withColumn("cls", F.lit(UNTYPED))
    )
    return types.unionByName(untyped)


def resolved_value_types(data: DataFrame, obj_types: DataFrame) -> DataFrame:
    object_classes = obj_types.select("o", F.col("cls").alias("object_class")).distinct()
    resolved = data.alias("data").join(
        object_classes.alias("types"),
        (F.col("data.o") == F.col("types.o")) & (F.col("data.okind") == "iri"),
        "left",
    )
    value_type = (
        F.when(F.col("okind") == "literal", F.coalesce("dt", F.lit(XSD_STRING)))
        .when(F.col("okind") == "bnode", F.lit(BNODE))
        .otherwise(F.coalesce("object_class", F.lit(IRI_ANY)))
    )
    return resolved.select("s", "p", value_type.alias("vtype")).distinct()
