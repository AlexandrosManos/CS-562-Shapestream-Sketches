"""Self-contained regression checks for SparkState.get_active_memberships.

Run from kit/: PYTHONPATH=. python tests/test_active_memberships.py
No external fixtures or datasets required.
"""

import os
from itertools import product
from tempfile import TemporaryDirectory
from unittest.mock import PropertyMock, patch

from pyspark.sql import SparkSession

from engine.spark_state import SparkState
from shapestream.common import RDF_TYPE, UNTYPED, BNODE, IRI_ANY, XSD_STRING


NS = "urn:membership-test:"

A, B, C, D, X, Y, E = (
    NS + name for name in
    ("alice", "bob", "carol", "dave", "org", "unknown", "excluded")
)

PERSON, AGENT, ORG, HIDDEN, MISSING = (
    NS + name for name in
    ("Person", "Agent", "Org", "Hidden", "Missing")
)

KNOWS, NAME, TAG, PRIVATE = (
    NS + name for name in
    ("knows", "name", "tag", "private")
)

INTEGER = "http://www.w3.org/2001/XMLSchema#integer"
EXCLUDED_DT = NS + "excludedDatatype"

EVENT_SCHEMA = (
    "seq long, epoch int, op string, "
    "s string, p string, o string, "
    "okind string, dt string, lang string"
)


def event(op, s, p, o, okind="iri", dt=None, lang=None):
    return (op, s, p, o, okind, dt, lang)


# The test graph evolves over five epochs.
# Y has no outgoing triples or type.
# D is a typed-only entity.
# E and PRIVATE are deliberately not requested.

EPOCHS = [
    [
        event("+", A, RDF_TYPE, PERSON),
        event("+", B, RDF_TYPE, PERSON),
        event("+", X, RDF_TYPE, ORG),
        event("+", D, RDF_TYPE, AGENT),
        event("+", E, RDF_TYPE, HIDDEN),
        event("+", A, KNOWS, B),
        event("+", A, KNOWS, Y),
        event("+", A, NAME, "Alice", "literal"),
        event("+", A, NAME, "A.", "literal", XSD_STRING),
        event("+", A, NAME, "excluded datatype", "literal", EXCLUDED_DT),
        event("+", A, PRIVATE, "secret", "literal"),
        event("+", B, NAME, "Bob", "literal"),
        event("+", C, NAME, "Carol", "literal", XSD_STRING),
        event("+", C, KNOWS, X),
        event("+", E, NAME, "Excluded", "literal"),
    ],
    [
        event("+", B, KNOWS, Y),
        event("+", B, NAME, "42", "literal", INTEGER),
        event("+", C, TAG, "_:tag1", "bnode"),
    ],
    [
        event("-", A, KNOWS, Y),
        event("-", A, NAME, "Alice", "literal"),
        event("-", C, NAME, "Carol", "literal", XSD_STRING),
        event("-", B, KNOWS, Y),
    ],
    [
        event("-", B, RDF_TYPE, PERSON),
        event("+", B, RDF_TYPE, AGENT),
        event("+", C, RDF_TYPE, PERSON),
    ],
    [
        event("-", X, RDF_TYPE, ORG),
        event("+", X, RDF_TYPE, AGENT),
        event("-", B, RDF_TYPE, AGENT),
    ],
]


# Expected memberships, manually specified independently
# of the SparkState implementation.

EXPECTED = [
    {
        # Epoch 0: initial graph
        "class": {
            (PERSON,): (A, B),
            (AGENT,): (D,),
            (ORG,): (X,),
            (UNTYPED,): (C,),
        },
        "property": {
            (PERSON, KNOWS): (A,),
            (PERSON, NAME): (A, B),
            (UNTYPED, NAME): (C,),
            (UNTYPED, KNOWS): (C,),
        },
        "constraint": {
            (PERSON, KNOWS, PERSON): (A,),
            (PERSON, KNOWS, IRI_ANY): (A,),
            (PERSON, NAME, XSD_STRING): (A, B),
            (UNTYPED, NAME, XSD_STRING): (C,),
            (UNTYPED, KNOWS, ORG): (C,),
        },
    },
    {
        # Epoch 1: insertions
        "class": {
            (PERSON,): (A, B),
            (AGENT,): (D,),
            (ORG,): (X,),
            (UNTYPED,): (C,),
        },
        "property": {
            (PERSON, KNOWS): (A, B),
            (PERSON, NAME): (A, B),
            (UNTYPED, NAME): (C,),
            (UNTYPED, KNOWS): (C,),
            (UNTYPED, TAG): (C,),
        },
        "constraint": {
            (PERSON, KNOWS, PERSON): (A,),
            (PERSON, KNOWS, IRI_ANY): (A, B),
            (PERSON, NAME, XSD_STRING): (A, B),
            (PERSON, NAME, INTEGER): (B,),
            (UNTYPED, NAME, XSD_STRING): (C,),
            (UNTYPED, KNOWS, ORG): (C,),
            (UNTYPED, TAG, BNODE): (C,),
        },
    },
    {
        # Epoch 2: deletions
        "class": {
            (PERSON,): (A, B),
            (AGENT,): (D,),
            (ORG,): (X,),
            (UNTYPED,): (C,),
        },
        "property": {
            (PERSON, KNOWS): (A,),
            (PERSON, NAME): (A, B),
            (UNTYPED, KNOWS): (C,),
            (UNTYPED, TAG): (C,),
        },
        "constraint": {
            (PERSON, KNOWS, PERSON): (A,),
            (PERSON, NAME, XSD_STRING): (A, B),
            (PERSON, NAME, INTEGER): (B,),
            (UNTYPED, KNOWS, ORG): (C,),
            (UNTYPED, TAG, BNODE): (C,),
        },
    },
    {
        # Epoch 3: subject type changes
        "class": {
            (PERSON,): (A, C),
            (AGENT,): (B, D),
            (ORG,): (X,),
        },
        "property": {
            (PERSON, KNOWS): (A, C),
            (PERSON, NAME): (A,),
            (PERSON, TAG): (C,),
            (AGENT, NAME): (B,),
        },
        "constraint": {
            (PERSON, KNOWS, AGENT): (A,),
            (PERSON, KNOWS, ORG): (C,),
            (PERSON, NAME, XSD_STRING): (A,),
            (PERSON, TAG, BNODE): (C,),
            (AGENT, NAME, XSD_STRING): (B,),
            (AGENT, NAME, INTEGER): (B,),
        },
    },
    {
        # Epoch 4: object type changes
        "class": {
            (PERSON,): (A, C),
            (AGENT,): (D, X),
            (UNTYPED,): (B,),
        },
        "property": {
            (PERSON, KNOWS): (A, C),
            (PERSON, NAME): (A,),
            (PERSON, TAG): (C,),
            (UNTYPED, NAME): (B,),
        },
        "constraint": {
            (PERSON, KNOWS, IRI_ANY): (A,),
            (PERSON, KNOWS, AGENT): (C,),
            (PERSON, NAME, XSD_STRING): (A,),
            (PERSON, TAG, BNODE): (C,),
            (UNTYPED, NAME, XSD_STRING): (B,),
            (UNTYPED, NAME, INTEGER): (B,),
        },
    },
]


def test_active_memberships():
    spark = (
        SparkSession.builder.master("local[2]")
        .appName("test-active-memberships")
        .config("spark.sql.shuffle.partitions", "4")
        .config("spark.ui.enabled", "false")
        .getOrCreate()
    )

    spark.sparkContext.setLogLevel("WARN")

    classes = (PERSON, AGENT, ORG, UNTYPED, MISSING)
    properties = (KNOWS, NAME, TAG)

    value_types = (
        PERSON, AGENT, ORG,
        IRI_ANY, XSD_STRING, INTEGER, BNODE
    )

    requests = {
        "class": ("cls",),
        "property": ("cls", "p"),
        "constraint": ("cls", "p", "vtype"),
    }

    try:
        keys = {
            "class": spark.createDataFrame(
                [(c,) for c in classes],
                "cls string"
            ),
            "property": spark.createDataFrame(
                list(product(classes, properties)),
                "cls string, p string"
            ),
            "constraint": spark.createDataFrame(
                list(product(classes, properties, value_types)),
                "cls string, p string, vtype string"
            ),
        }

        passed = 0
        seq = 0

        with TemporaryDirectory(
            prefix="membership-test-"
        ) as state_dir, patch.dict(
            os.environ,
            {
                "SHAPESTREAM_GRAPH_REPARTITION": "0",
                "SHAPESTREAM_GRAPH_COMPRESSION": "snappy",
            }
        ):
            state = SparkState(
                spark,
                state_dir=state_dir,
                num_buckets=4
            )

            for epoch, changes in enumerate(EPOCHS):
                rows = [
                    (seq + i, epoch, *change)
                    for i, change in enumerate(changes)
                ]

                seq += len(changes)

                state.apply_batch(
                    spark.createDataFrame(rows, EVENT_SCHEMA)
                )

                for kind, key_columns in requests.items():
                    columns = (*key_columns, "s")

                    expected = {
                        (*key, subject)
                        for key, subjects
                        in EXPECTED[epoch][kind].items()
                        for subject in subjects
                    }

                    result = state.get_active_memberships(
                        kind, keys[kind]
                    )

                    actual_rows = [
                        tuple(row[c] for c in columns)
                        for row in result.collect()
                    ]

                    actual = set(actual_rows)

                    assert (
                        actual == expected
                        and len(actual_rows) == len(actual)
                    ), (
                        f"Epoch {epoch}, {kind}: "
                        f"missing={expected - actual}, "
                        f"unexpected={actual - expected}, "
                        f"duplicates={len(actual_rows) - len(actual)}"
                    )

                    passed += 1

                    print(
                        f"[OK] Epoch {epoch}: {kind} "
                        f"({len(actual)} memberships)",
                        flush=True
                    )

                state.cleanup()

            # Typed-only class retrieval must not access
            # the data_triples table.
            # At epoch 4, only A and C belong to PERSON.

            typed_keys = spark.createDataFrame(
                [(PERSON,)], "cls string"
            )

            with patch.object(
                SparkState,
                "data_triples",
                new_callable=PropertyMock,
                side_effect=AssertionError(
                    "Unexpected data_triples access"
                ),
            ):
                result = state.get_active_memberships(
                    "class", typed_keys
                )

                actual_rows = [
                    (r.cls, r.s)
                    for r in result.collect()
                ]

                assert set(actual_rows) == {
                    (PERSON, A),
                    (PERSON, C)
                }

                assert len(actual_rows) == 2, (
                    "Duplicate typed memberships"
                )

            print(
                "[OK] Typed-only class retrieval skips data_triples",
                flush=True
            )

        assert passed == 15

        print(
            f"[OK] {passed}/15 membership checks passed",
            flush=True
        )

        print("[OK] 16/16 total checks passed", flush=True)

    finally:
        spark.stop()


if __name__ == "__main__":
    test_active_memberships()