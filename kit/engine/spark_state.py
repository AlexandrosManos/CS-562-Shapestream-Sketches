from __future__ import annotations
from pyspark.sql import SparkSession, DataFrame
from shapestream.common import RDF_TYPE
from pyspark.sql.types import StructType, StructField, StringType, LongType
from pyspark.sql.window import Window
from pyspark.sql import functions as F
from engine.contracts import TouchedSlice
from engine import profiling
from pathlib import Path
import shutil
import tempfile
import os

class SparkState:
    def __init__(self, spark: SparkSession, state_dir: str | None = None, num_buckets: int = 16) -> None:
        if not isinstance(spark, SparkSession):
            raise TypeError("Expected valid instance of SparkSession")
        if num_buckets < 1:
            raise ValueError("num_buckets must be >= 1")

        self.session = spark
        self._temp_dir = None

        if state_dir is None:
            self._temp_dir = tempfile.TemporaryDirectory(prefix="shapestream_")
            state_dir = self._temp_dir.name

        self.state_dir = state_dir

        self.state_version = 0
        self.num_buckets = num_buckets

        # maximum number of delta batches per bucket before compaction
        self.compaction_threshold = int(
            os.environ.get("SHAPESTREAM_COMPACTION_THRESHOLD", "8")
        )

        if self.compaction_threshold < 1:
            raise ValueError("compaction threshold must be >= 1")

        # target Parquet row group size in bytes
        self.row_group_size = int(
            os.environ.get(
                "SHAPESTREAM_ROW_GROUP_SIZE",
                str(1024 * 1024)
            )
        )

        if self.row_group_size < 1:
            raise ValueError("row group size must be >= 1")

        # maximum number of keys collected for selective reads
        self.max_selective_keys = int(
            os.environ.get(
                "SHAPESTREAM_MAX_SELECTIVE_KEYS",
                "2048"
            )
        )

        if self.max_selective_keys < 0:
            raise ValueError("max selective keys must be >= 0")

        # base bucket paths
        self.bucket_paths = {
            "entity_types": {},
            "data_triples": {},
            "reverse_refs": {}
        }

        # ordered delta paths for each bucket
        self.delta_paths = {
            "entity_types": {},
            "data_triples": {},
            "reverse_refs": {}
        }

        state_path = Path(self.state_dir)
        state_path.mkdir(parents=True, exist_ok=True)

        for folder in state_path.glob("batch_*"):
            if folder.is_dir() and folder.name[6:].isdigit():
                shutil.rmtree(folder)

        # SCHEMAS
        self.entity_types_schema = StructType([
                                        StructField("s", StringType(), False),
                                        StructField("cls", StringType(), False)
        ])

        self.data_triples_schema = StructType([
                                        StructField("s", StringType(), False),
                                        StructField("p", StringType(), False),
                                        StructField("o", StringType(), False),
                                        StructField("okind", StringType(), False),
                                        StructField("dt", StringType(), True),
                                        StructField("lang", StringType(), True),
        ])

        self.reverse_refs_schema = StructType([
                                        StructField("o", StringType(), False),
                                        StructField("s", StringType(), False),
                                        StructField("p", StringType(), False),
                                        StructField("dt", StringType(), True),
                                        StructField("lang", StringType(), True)
        ])

        
    @property
    def entity_types(self) -> DataFrame:
        return self._read_buckets(
            "entity_types",
            self._active_bucket_ids("entity_types"),
            self.entity_types_schema
        )

    @property
    def data_triples(self) -> DataFrame:
        return self._read_buckets(
            "data_triples",
            self._active_bucket_ids("data_triples"),
            self.data_triples_schema
        )

    @property
    def reverse_refs(self) -> DataFrame:
        return self._read_buckets(
            "reverse_refs",
            self._active_bucket_ids("reverse_refs"),
            self.reverse_refs_schema
        )


    def apply_batch(self, batch_df:DataFrame) -> tuple[TouchedSlice, TouchedSlice]:

        # i find same triples to keep the latest change 
        latest_win = Window.partitionBy("s", "p", "o", "okind", "dt", "lang").orderBy(F.col("seq").desc())
        latest_events = batch_df.withColumn("rn", F.row_number().over(latest_win)).filter(F.col("rn") == 1).drop("rn")
        latest_events = latest_events.persist()

        try:
        
            # first splitting the input for changes in temp buffers 
            type_events = latest_events.filter((F.col("p") == RDF_TYPE) & (F.col("okind") == "iri"))
            triple_events = latest_events.filter(F.col("p") != RDF_TYPE)

            with profiling.phase(self.session, "event_buckets"):
                type_s_buckets, triple_s_buckets, triple_o_buckets = self._event_buckets(latest_events)

            # i have both direct and indirect changes on the graph after getting the info from the batch
            direct_sub = latest_events.select("s").distinct()

            reverse_keys = None

            if (type_s_buckets and self.state_version > 0 and self.max_selective_keys > 0):
                with profiling.phase(self.session, "reverse_keys"):
                    _, reverse_keys = self._get_read_selection(type_events.select(F.col("s").alias("o")), "o")

            reverse_subset = self._read_buckets("reverse_refs", type_s_buckets, self.reverse_refs_schema, key="o", key_values=reverse_keys)

            indir_sub = reverse_subset.join(type_events, reverse_subset["o"] == type_events["s"], how="inner").select(reverse_subset["s"]).distinct()
            touched = direct_sub.union(indir_sub).distinct()
            with profiling.phase(self.session, "touched"):
                touched = touched.localCheckpoint(eager=True)

            with profiling.phase(self.session, "touched_buckets"):
                touched_buckets, touched_keys = self._get_read_selection(touched, "s")

            data_subset = self._read_buckets("data_triples", touched_buckets, self.data_triples_schema, key="s", key_values=touched_keys)

            types_subset = self._read_buckets("entity_types", touched_buckets, self.entity_types_schema, key="s", key_values=touched_keys)
    
            triples_bef = touched.join(data_subset, on="s", how="inner")
            types_bef = touched.join(types_subset, on="s", how="inner")

            iri_triples_bef = triples_bef.filter(F.col("okind") == "iri")

            with profiling.phase(self.session, "obj_buckets_before"):

                if self.state_version > 0 and self.max_selective_keys > 0:
                    inserted_objects = triple_events.filter((F.col("op") == "+") & (F.col("okind") == "iri")).select("o")
                    read_objects = iri_triples_bef.select("o").unionByName(inserted_objects)

                    obj_buckets_bef, obj_keys = self._get_read_selection(read_objects, "o")
                else:
                    obj_buckets_bef = self._get_bucket_ids(iri_triples_bef, "o")
                    obj_keys = None

            obj_types_subset = self._read_buckets("entity_types", obj_buckets_bef, self.entity_types_schema, key="s", key_values=obj_keys)

            obj_types_bef = iri_triples_bef.join(obj_types_subset, iri_triples_bef["o"] == obj_types_subset["s"], how="inner").select(iri_triples_bef["o"], obj_types_subset["cls"]).distinct()
            
            bef_slice = TouchedSlice(types_df=types_bef, data_df=triples_bef, obj_types_df=obj_types_bef)

            # now i add/ del on kg first on types
            type_add = type_events.filter(type_events["op"] == "+").select(F.col("s"), F.col("o").alias("cls"))
            type_del = type_events.filter(type_events["op"] == "-").select(F.col("s"), F.col("o").alias("cls"))

            self._update_buckets("entity_types", "s", type_s_buckets, type_add, type_del, self.entity_types_schema)

            # here i do the same in data_triples
            triple_add = triple_events.filter(triple_events["op"] == "+").select(F.col("s"), F.col("p"), F.col("o"), F.col("okind"), F.col("dt"), F.col("lang"))
            triple_del = triple_events.filter(triple_events["op"] == "-").select(F.col("s"), F.col("p"), F.col("o"), F.col("okind"), F.col("dt"), F.col("lang"))

            reverse_add = triple_add.filter(F.col("okind") == "iri").select("o", "s", "p", "dt", "lang")
            reverse_del = triple_del.filter(F.col("okind") == "iri").select("o", "s", "p", "dt", "lang")
            
            self._update_buckets(
                "reverse_refs",
                "o",
                triple_o_buckets,
                reverse_add,
                reverse_del,
                self.reverse_refs_schema
            )

            self._update_buckets(
                "data_triples",
                "s",
                triple_s_buckets,
                triple_add,
                triple_del,
                self.data_triples_schema
            )
            
            data_subset_aft = self._read_buckets("data_triples", touched_buckets, self.data_triples_schema, key="s", key_values=touched_keys)

            types_subset_aft = self._read_buckets("entity_types", touched_buckets, self.entity_types_schema, key="s", key_values=touched_keys)

            triples_aft = touched.join(data_subset_aft, on="s", how="inner")
            types_aft = touched.join(types_subset_aft, on="s", how="inner")

            iri_triples_aft = triples_aft.filter(F.col("okind") == "iri")

            # objects after the batch = objects before + objects of inserted IRI triples, so this
            # superset is correct without another collect (the join on o filters the extras)
            obj_buckets_aft = sorted(set(obj_buckets_bef) | set(triple_o_buckets))

            obj_types_subset_aft = self._read_buckets("entity_types", obj_buckets_aft, self.entity_types_schema, key="s", key_values=obj_keys)

            obj_types_aft = iri_triples_aft.join(obj_types_subset_aft, iri_triples_aft["o"] == obj_types_subset_aft["s"], how="inner").select(iri_triples_aft["o"], obj_types_subset_aft["cls"]).distinct()

            self.state_version += 1
            
            aft_slice = TouchedSlice(
                                    types_df= types_aft,
                                    data_df= triples_aft,
                                    obj_types_df= obj_types_aft
            )

            result = (bef_slice, aft_slice)
            assert isinstance(result, tuple)
            assert len(result) == 2
            assert all(isinstance(x, TouchedSlice) for x in result)
            
            return result

        finally:
            latest_events.unpersist()


    
    ###################
    # psilo prive
    ##################
    def _active_bucket_ids(self, table: str) -> list[int]:
        return sorted(
            set(self.bucket_paths[table]) |
            set(self.delta_paths[table])
        )


    def _bucket_expr(self, col):
        return F.pmod(F.xxhash64(col), F.lit(self.num_buckets)).cast("int")


    def _with_bucket(self, df: DataFrame, key: str) -> DataFrame:
        return df.withColumn("bucket", self._bucket_expr(F.col(key)))

    def _write_sorted_buckets(self, df: DataFrame, key: str, path: str, mode: str) -> None:
        bucketed = self._with_bucket(df, key)

        sorted_df = bucketed.repartition(
            self.num_buckets, "bucket"
        ).sortWithinPartitions("bucket", key)

        sorted_df.write.mode(mode).option(
            "parquet.block.size", self.row_group_size
        ).partitionBy("bucket").parquet(path)


    def _event_buckets(self, events: DataFrame) -> tuple[list[int], list[int], list[int]]:
        is_type = (F.col("p") == RDF_TYPE) & (F.col("okind") == "iri")
        is_triple = F.col("p") != RDF_TYPE
        rows = events.select(
            F.when(is_type, self._bucket_expr(F.col("s"))).alias("type_s"),
            F.when(is_triple, self._bucket_expr(F.col("s"))).alias("triple_s"),
            F.when(is_triple & (F.col("okind") == "iri"), self._bucket_expr(F.col("o"))).alias("triple_o"),
        ).distinct().collect()

        def pick(name: str) -> list[int]:
            return sorted({r[name] for r in rows if r[name] is not None})

        return pick("type_s"), pick("triple_s"), pick("triple_o")

    
    def _read_buckets(self, table: str, bucket_ids, schema: StructType, key: str | None = None, key_values: list[str] | None = None) -> DataFrame:
        bucket_ids = list(bucket_ids)
        columns = schema.fieldNames()

        if key_values is not None:

            if key not in columns:
                raise ValueError("Invalid selective read key")

            if not key_values:
                return self.session.createDataFrame([], schema)

        base_paths = [
            self.bucket_paths[table][b]
            for b in bucket_ids
            if b in self.bucket_paths[table]
        ]

        delta_paths = [
            path
            for b in bucket_ids
            for path in self.delta_paths[table].get(b, [])
        ]

       # read base files
        if base_paths:
            base = self.session.read.schema(schema).parquet(*base_paths)
        else:
            base = self.session.createDataFrame([], schema)

        # selective read of base rows
        if key_values is not None:
            base = base.filter(F.col(key).isin(key_values))

        # no changes to apply
        if not delta_paths:
            return base

        # schema for delta files
        delta_schema = StructType(
            list(schema.fields) + [
                StructField("_op", StringType(), False),
                StructField("_version", LongType(), False)
            ]
        )

        # treat base rows as older insertions
        base = base.withColumn("_op", F.lit("+"))
        base = base.withColumn("_version", F.lit(-1).cast("long"))

        # read all relevant delta files
        deltas = self.session.read.schema(delta_schema).parquet(*delta_paths)

        # selective read of delta rows
        if key_values is not None:
            deltas = deltas.filter(F.col(key).isin(key_values))

        combined = base.unionByName(deltas)

        # keep the latest operation for each row
        latest_win = Window.partitionBy(*columns).orderBy(
            F.col("_version").desc(),
            F.when(F.col("_op") == "+", 1).otherwise(0).desc()
        )

        latest = combined.withColumn(
            "_rn", F.row_number().over(latest_win)
        ).filter(F.col("_rn") == 1)

        # only active rows belong to the current state
        return latest.filter(
            F.col("_op") == "+"
        ).select(*columns)


    def _get_read_selection(self, df: DataFrame, key: str) -> tuple[list[int], list[str] | None]:
        # initial load or selective reads disabled
        if self.state_version == 0 or self.max_selective_keys == 0:
            return self._get_bucket_ids(df, key), None

        distinct_keys = df.select(key).distinct()

        rows = self._with_bucket(
            distinct_keys, key
        ).limit(
            self.max_selective_keys + 1
        ).collect()

        # too many keys: fall back to regular bucket reads
        if len(rows) > self.max_selective_keys:
            return self._get_bucket_ids(df, key), None

        bucket_ids = sorted({
            row["bucket"] for row in rows
        })

        key_values = [
            row[key] for row in rows
        ]

        return bucket_ids, key_values


    def _get_bucket_ids(self, df: DataFrame, key: str) -> list[int]:
        return [
            row["bucket"]
            for row in self._with_bucket(df, key)
            .select("bucket")
            .distinct()
            .collect()
        ]


    def _compact_buckets(self, table: str, key: str, affected: list[int], schema: StructType) -> None:
        compact_ids = [
            b for b in affected
            if len(self.delta_paths[table].get(b, []))
            >= self.compaction_threshold
        ]

        if not compact_ids:
            return

        # reconstruct the current state of these buckets
        current = self._read_buckets(
            table, compact_ids, schema
        )

        path = (
            f"{self.state_dir.rstrip('/')}"
            f"/batch_{self.state_version}/compact_{table}"
        )

        # write a new base without overwriting existing files
        with profiling.phase(self.session, "compact"):
            self._write_sorted_buckets(current, key, path, "errorifexists")

        # update active bucket metadata
        for bucket_id in compact_ids:

            bucket_path = f"{path}/bucket={bucket_id}"

            if Path(bucket_path).is_dir():
                self.bucket_paths[table][bucket_id] = bucket_path
            else:
                self.bucket_paths[table].pop(bucket_id, None)

            # deltas are now included in the new base
            self.delta_paths[table].pop(bucket_id, None)

        profiling.record(
            "compaction",
            table=table,
            compacted=len(compact_ids),
            total=self.num_buckets
        )


    def _append_deltas(self, table: str, key: str, affected: list[int], additions: DataFrame, deletions: DataFrame, schema: StructType) -> None:
        if not affected:
            return

        columns = schema.fieldNames()

        delta_add = additions.select(*columns).withColumn(
            "_op", F.lit("+")
        )

        delta_del = deletions.select(*columns).withColumn(
            "_op", F.lit("-")
        )

        delta = delta_add.unionByName(delta_del)

        delta = delta.withColumn(
            "_version", F.lit(self.state_version).cast("long")
        )

        path = (
            f"{self.state_dir.rstrip('/')}"
            f"/batch_{self.state_version}/delta_{table}"
        )

        with profiling.phase(self.session, f"write.{table}"):
            self._write_sorted_buckets(delta, key, path, "errorifexists")

        for bucket_id in affected:
            bucket_path = f"{path}/bucket={bucket_id}"

            if Path(bucket_path).is_dir():
                self.delta_paths[table].setdefault(
                    bucket_id, []
                ).append(bucket_path)

        profiling.record(
            "buckets",
            table=table,
            rewritten=0,
            appended=len(affected),
            total=self.num_buckets
        )


    def _update_buckets(self, table: str, key: str, affected: list[int], additions: DataFrame, deletions: DataFrame, schema: StructType) -> None:
        columns = schema.fieldNames()

        if not affected:
            return

        if self.state_version > 0:
            self._append_deltas(
                table,
                key,
                affected,
                additions,
                deletions,
                schema
            )

            self._compact_buckets(
                table,
                key,
                affected,
                schema
            )

            return
        
        current = self._read_buckets(table, affected, schema).select(*columns)

        updated = current.subtract(deletions.select(*columns))
        updated = updated.unionByName(additions.select(*columns)).distinct()

        path = f"{self.state_dir.rstrip('/')}/batch_{self.state_version}/{table}"

        with profiling.phase(self.session, f"write.{table}"):
            self._write_sorted_buckets(updated, key, path, "overwrite")

        profiling.record("buckets", table=table, rewritten=len(affected), total=self.num_buckets)

        for bucket_id in affected:
            bucket_path = f"{path}/bucket={bucket_id}"

            if Path(bucket_path).is_dir():
                self.bucket_paths[table][bucket_id] = bucket_path
            else:
                self.bucket_paths[table].pop(bucket_id, None)


    def _active_paths(self) -> set[Path]:

        base_paths = {
            Path(path)
            for table in self.bucket_paths.values()
            for path in table.values()
        }

        delta_paths = {
            Path(path)
            for table in self.delta_paths.values()
            for paths in table.values()
            for path in paths
        }

        return base_paths | delta_paths

    ###################
    # public
    ###################
    def cleanup(self) -> None:
        """Remove obsolete bucket versions.

        Must be called after aggregator.update(before_slice, after_slice)
        has completed successfully and the old slices are no longer needed.
        """
        active_paths = self._active_paths()

        state_path = Path(self.state_dir)

        for folder in state_path.glob("batch_*"):
            if folder.is_dir() and folder.name[6:].isdigit():

                for bucket in folder.glob("*/bucket=*"):
                    if bucket.is_dir() and bucket not in active_paths:
                        shutil.rmtree(bucket)

                if not any(folder.glob("*/bucket=*")):
                    shutil.rmtree(folder)


    def state_bytes(self) -> int:
        return sum(
            file.stat().st_size
            for path in self._active_paths()
            for file in path.rglob("*.parquet")
            if file.is_file()
        )
    