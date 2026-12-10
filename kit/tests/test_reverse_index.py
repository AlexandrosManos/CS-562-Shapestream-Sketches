import tempfile

from engine.spark_state import SparkState
from shapestream.spark_io import EVENT_SCHEMA, get_spark
from shapestream.common import RDF_TYPE


def main():
    spark = get_spark("slim_reverse_test")

    try:
        with tempfile.TemporaryDirectory() as path:
            state = SparkState(spark, path)

            def apply(rows):
                return state.apply_batch(
                    spark.createDataFrame(rows, EVENT_SCHEMA)
                )

            # Multiple properties connecting the same entities
            apply([
                (0, 0, "+", "Alice", "knows", "Bob", "iri", None, None),
                (1, 0, "+", "Alice", "worksWith", "Bob", "iri", None, None)
            ])

            assert state.reverse_refs.count() == 2
            state.cleanup()
            print("[PASS] Multiple reverse references")

            # Delete only one connection
            apply([
                (2, 1, "-", "Alice", "knows", "Bob", "iri", None, None)
            ])

            assert state.reverse_refs.count() == 1
            state.cleanup()
            print("[PASS] Partial deletion")

            # Object type change must affect Alice
            before, after = apply([
                (3, 2, "+", "Bob", RDF_TYPE, "Person", "iri", None, None)
            ])

            assert {r.s for r in after.data_df.collect()} == {"Alice"}
            assert state.reverse_refs.count() == 1
            state.cleanup()
            print("[PASS] Indirect subject lookup")

            # Delete the remaining connection
            apply([
                (4, 3, "-", "Alice", "worksWith", "Bob", "iri", None, None)
            ])

            assert state.reverse_refs.count() == 0
            state.cleanup()
            print("[PASS] Last reference deletion")

            # Object type change must not affect Alice anymore
            before, after = apply([
                (5, 4, "-", "Bob", RDF_TYPE, "Person", "iri", None, None)
            ])

            assert after.data_df.count() == 0
            state.cleanup()
            print("[PASS] No stale reverse references")

            print("ALL 5 REVERSE INDEX CHECKS PASSED")

    finally:
        spark.stop()


if __name__ == "__main__":
    main()