# Member 4 · Checkpoint 2 · Task 2 Review

**Status — Complete.** The standalone epoch-merge manager rebuilds affected groups after deletions. Wiring its rebuild callback to live Spark state belongs to [Task 4](MEMBER_4_CHECKPOINT_2.md#tasks).

## Agreed design

- Keep one saved HLL per statistical group and a separate HLL for that group's additions during the open epoch. A group represents a class `(cls)`, a property within a class `(cls, p)`, or a value-type constraint `(cls, p, vtype)`. The item hashed by every sketch is the subject ID.
- A group becomes *dirty* when a subject leaves it. At the checkpoint, merge pending additions for groups that stayed clean. For each dirty group, replace its saved HLL with a fresh sketch of **all subjects active in that group at the checkpoint**. If two subjects gave the same register ranks 5 and 2 and the first leaves, the rebuild restores rank 2. A merge can only keep or raise the stored rank.
- A whole-group rebuild processes every remaining subject in an affected group. It uses current group membership, so there is no insertion-epoch index to maintain.

## What was implemented

[`EpochMergeHLLManager`](../kit/engine/epoch_merge_hll.py#L8) reuses the [`HyperLogLog` counter](../kit/engine/hll_sketches.py) and applies the whole-group rebuild design.

1. **Constructor.** Keep the configured precision, saved sketches, pending addition sketches, and the set of dirty keys. Saved sketches carry forward across epochs.
2. **`add_item(key, item)` and `mark_dirty(key)`.** Add an entering subject to the pending HLL for its group. Mark a group dirty on a membership removal, including when it has no saved sketch yet. If a paper loses one of two authors, it still belongs to `(Article, author)`. Losing its last author removes that membership. The engine determines these transitions from before and after memberships.
3. **`end_epoch_cleanup(rebuild_fn)`.** Call the callback once per dirty key and validate all returned sketches before changing the saved state. A callback error or invalid result leaves the epoch available for retry. Merge pending additions for clean groups and replace the saved sketches for dirty groups. The rebuilt sketch already includes any additions that survived the epoch. Clear the pending sketches and dirty keys after successful cleanup.
4. **`estimate(key)`.** Return zero if the key has no sketch. For a clean key during the epoch, estimate the union of saved and pending registers without changing either sketch. Treat reads of a dirty key before cleanup as provisional. Publish the checkpoint's estimates only after cleanup, when those keys have been rebuilt.
5. **`byte_size()`.** Sum the register payload bytes of all saved and pending HLLs currently retained. With `p=10`, a group with both sketches contributes 2,048 bytes before cleanup and 1,024 bytes if one sketch remains afterward.

## Verification

Focused checks with an in-memory rebuild callback confirmed that clean groups merge their additions and dirty groups match a fresh sketch of the remaining subjects. A subject that joined and left during the epoch was absent from the rebuilt sketch. An emptied group and an unknown key both estimated zero. The checks also confirmed that a wrong-precision rebuild leaves the epoch retryable, successful cleanup clears pending state, and the reported payload reflects the sketches still retained.

## Handoff

Start with an in-memory callback that builds an HLL from a small mapping of group keys to final subject IDs. During `SketchEngine` integration, use `SparkState.get_active_memberships(kind, keys_df)` to query dirty keys in batches by kind. Spark returns distinct subjects with their group keys as `(cls, s)`, `(cls, p, s)`, or `(cls, p, vtype, s)`. Query after the current epoch's updates have been applied and before any updates from the next epoch. Build the sketches in Spark and make the compact results available to the manager's per-key callback. A requested group with no returned rows receives an empty sketch. [Spark membership API](https://github.com/AlexandrosManos/CS-562-Shapestream-Sketches/blob/feature/spark-state/kit/engine/spark_state.py#L93-L108)

