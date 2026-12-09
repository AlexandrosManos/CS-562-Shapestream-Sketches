"""Run the HyperLogLog workflow with python -m engine.try_hll from kit/."""

if __package__:
    from .hll_sketches import HyperLogLog
else:
    from hll_sketches import HyperLogLog


def try_init(p: int) -> None:
    sketch = HyperLogLog(p)
    print(f"p = {sketch.p}, registers = {len(sketch.registers)}")
    print(f"First four registers: {list(sketch.registers[:4])}")


def try_add(item: str) -> None:
    sketch = HyperLogLog()
    print(f"Calling add({item!r})")
    sketch.add(item)


def try_merge() -> None:
    left = HyperLogLog(p=10)
    right = HyperLogLog(p=10)

    # Set the registers directly so the example does not depend on the hash.
    left.registers[:5] = bytes([0, 3, 1, 5, 0])
    right.registers[:5] = bytes([2, 1, 1, 4, 6])

    print(f"Before merge, left:  {list(left.registers[:5])}")
    print(f"Before merge, right: {list(right.registers[:5])}")
    left.merge(right)
    print(f"After merge, left:   {list(left.registers[:5])}")


def try_full_example(p: int = 10) -> None:
    first_batch = ["paper-42", "paper-07", "paper-42"]
    second_batch = ["paper-07", "paper-99"]
    first_sketch = HyperLogLog(p)
    second_sketch = HyperLogLog(p)

    for subject_id in first_batch:
        first_sketch.add(subject_id)
    for subject_id in second_batch:
        second_sketch.add(subject_id)

    print(f"Precision: p = {p}")
    print(f"First batch:  {first_batch}, estimate = {first_sketch.count():.4f}")
    print(f"Second batch: {second_batch}, estimate = {second_sketch.count():.4f}")

    first_sketch.merge(second_sketch)
    exact_count = len(set(first_batch).union(second_batch))
    print(f"Merged estimate: {first_sketch.count():.4f}")
    print(f"Exact distinct count: {exact_count}")
    print(f"Register payload: {first_sketch.byte_size()} bytes")

    saved = first_sketch.to_bytes()
    restored = HyperLogLog.from_bytes(saved)
    print(f"Serialized sketch: {len(saved)} bytes")
    print(f"Restored precision: p = {restored.p}")
    print(f"Restored estimate: {restored.count():.4f}")
    print(f"Registers match: {restored.registers == first_sketch.registers}")


if __name__ == "__main__":
    # Comment out the full example and uncomment a call to try one method.
    try_full_example()

    # try_init(10)
    # try_init(12)
    # try_init(14)

    # try_add("paper-42")
    # try_add("12345")
    # try_add("paper-007")

    # try_merge()
