# Member 4 · Checkpoint 2 tasks 1–5

## Tasks

1. ✅ **Build the HyperLogLog counter.** Estimate how many distinct subjects belong to a class, have a property, or have a property with a given value type. Use a stable hash of each subject ID to select a register and rank. Keep the highest rank in each register so repeated IDs leave the sketch unchanged. Support the experiment precisions `10`, `12`, and `14`, and verify estimation, merging, and saving and restoring a sketch.
2. ✅ **Rebuild HLL sketches after deletions.** At the end of each epoch, merge pending additions for groups that only gained members. For groups that lost members, replace the saved sketches with sketches of their final active members. The standalone manager uses a rebuild callback. [Task 2 review](Task_2_Review.md)
3. ✅ **Handle deletions with Count-Min counters.** The standalone manager shares the HLL subject-to-register-and-rank mapping, applies signed membership changes, and reconstructs each register from the highest candidate rank with a positive estimate. [Task 3 review](Task_3_Review.md)
4. ? **Connect both methods to `SketchEngine`.** Compare Spark's before and after views and send updates only for subjects that joined or left a group. Let the existing runner choose the strategy. Finish any rebuild before publishing the epoch's class sizes, property and constraint support, and state size.
5. **Compare both methods with a worked epoch.** Use epoch 2 from the proposed walkthrough. A paper's venue gains the type `Conference`, so the paper leaves the generic IRI constraint group and joins the `Conference` constraint group. Trace how both methods update those groups, what they estimate, and where error or extra work can come from. Use the same epoch in the report and presentation.

## Branch and when to bring it in

[`feature/spark-state`](https://github.com/AlexandrosManos/CS-562-Shapestream-Sketches/tree/feature/spark-state) contains the [proposed Checkpoint 2 contracts and three example epochs](https://github.com/AlexandrosManos/CS-562-Shapestream-Sketches/blob/b83bf06b31dd5efa22d07debfa0718b0602119bd/kit/cp2_contracts/README.md). Commit [`b83bf06`](https://github.com/AlexandrosManos/CS-562-Shapestream-Sketches/commit/b83bf06b31dd5efa22d07debfa0718b0602119bd) adds `SparkState.get_active_memberships()`, which returns current subjects for selected class, property, or constraint groups.

- **Task 2 uses an in-memory callback for standalone verification.** The Spark API supplies live memberships when the rebuild is wired into the engine.
- **Task 1 can proceed independently.** Build and test the counter with sample subject IDs using the local scaffold. The branch's proposed contract is useful context for keeping the hash and register mapping consistent across both deletion strategies.
- **Task 4 is where the Spark API is needed.** Bring in the API when connecting the rebuild strategy to live graph state through `SketchEngine`.
- **Task 3 was verified with a collision-free stand-in.** Task 4 connects Member 3's signed Count-Min implementation to the manager. Task 5 can use the branch's example epochs for the worked example.
