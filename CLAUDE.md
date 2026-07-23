# CLAUDE.md

This file provides guidance to Claude Code (claude.ai/code) when working with code in this repository.

## What this is

Two standalone Python 3.9+ scripts (no package, no build step) that turn a BSON
document stream into a full-fidelity draft 2020-12 JSON Schema. The only runtime
dependency is `bson`, which ships with `pymongo`.

- `bson2schema.py` — the tool. Streams a `.bson` file and infers its schema.
- `gen_decimal_test.py` — generates tiny BSON fixtures of Decimal128 edge cases
  that ordinary uniform-scale data can't exercise.
- `gen_samples.py` — generates large BSON files (`small` / `big` records, N
  configurable) for timing `bson2schema` at scale. `--poly` is an orthogonal
  axis from `--case`: off = one uniform shape (no clustering work), on = unions /
  null / optional / a 5-branch `anyOf` sub-document.

## Commands

```bash
pip install -r requirements.txt          # just pymongo

# End-to-end smoke test (there is no test runner or suite):
./gen_decimal_test.py --out /tmp/dec.bson            # default --case mixed
./bson2schema.py --in /tmp/dec.bson                  # expect x-precision/x-scale per field
./bson2schema.py --in /tmp/dec.bson --first 2        # annotations withheld + $comment
./gen_decimal_test.py --case overflow --out /tmp/o.bson
./bson2schema.py --in /tmp/o.bson                    # MUST raise ValueError (>38 digits)
./gen_decimal_test.py --case nonfinite --out /tmp/n.bson
./bson2schema.py --in /tmp/n.bson                    # NaN/Infinity reported, no crash
```

Correctness of the decimal cases is self-documenting: `gen_decimal_test.py`'s
`CASES` table writes the expected `x-precision`/`x-scale` beside each field, so
verify by reading the emitted schema against that table rather than trusting the
accumulator.

```bash
# Timing at scale (gen_samples.py):
./gen_samples.py --case big -n 1000000 --out /tmp/big_1m.bson --seed 42
time ./bson2schema.py --in /tmp/big_1m.bson

# A/B the polymorphic path in isolation — same case + N, --poly toggled.
# --poly is deliberately kept ~size-neutral so any bson2schema delta is the
# branch/union clustering cost, not I/O:
./gen_samples.py --case big -n 1000000 --out /tmp/uniform.bson --seed 42
./gen_samples.py --case big -n 1000000 --poly --out /tmp/poly.bson --seed 42
time ./bson2schema.py --in /tmp/uniform.bson    # 0 unions (baseline)
time ./bson2schema.py --in /tmp/poly.bson       # unions + 5-branch details anyOf
```

Note: generating a `big` file runs ~24k docs/s, so a 10m-record file takes
several minutes and a few GB — the generation cost, not `bson2schema`, dominates
that wait.

## Architecture

Single-pass streaming accumulate-then-emit, all in `bson2schema.py`:

1. **`Inferer.add` / `_observe`** recursively walk each document, accumulating
   every value seen at a given location into a **`Node`** tree. A `Node` records
   scalar type counts, null count, array element sub-node, decimal maxima, and a
   list of object **`Branch`**es. Nothing is decided during accumulation.
2. **`Inferer.emit` / `_emit_node`** turn the accumulated `Node` tree into schema
   dicts, folding multiple observed shapes into an `anyOf` (or `oneOf`) union.

Two concepts carry most of the design intent — read these before changing behavior:

- **Polymorphism via `Branch` clustering.** Objects are not merged into one wide
  superset. `_pick_branch` groups object instances by *subset-compatible* key
  signature (`keys ⊆ b.keys or b.keys ⊆ keys`), so genuinely different shapes
  become separate union arms while optional fields stay inside one arm. This is
  the whole reason the tool exists vs. naïve flatten-and-lie inference.

- **Decimal128 precision/scale accumulation.** Decimal128 carries its exponent
  *per value*, so a field's scale is only a *maximum*, knowable only by a full
  scan. `_observe_decimal` folds each value's `as_tuple()` exponent into running
  `dec_max_int` / `dec_max_scale` on the node. `_decimal_schema` emits
  `x-precision`/`x-scale` — but with two hard rules:
  - `dec_max_int + dec_max_scale` can exceed 38 even when no single value does
    (widest int and deepest fraction from different docs). That **raises
    ValueError** rather than silently truncating downstream.
  - Under **any** sampling mode (`self.sampled`), the annotations are **withheld**
    entirely, because a sampled maximum is only a lower bound. Emitting it would
    look authoritative while silently truncating unseen rows.

## Invariants to preserve

- `x-precision`/`x-scale` are the point of the tool. They are emitted **only** on
  a full scan (no `--first`/`--sample`/`--samplePercent`). Any code path that
  leaks them under sampling is a correctness bug.
- Scalar type dispatch (`_DISPATCH` + `classify`): exact-type table first, then an
  `isinstance` fallback where **`bool` must be checked before `int`** (bool
  subclasses int in Python). Unhandled scalars raise rather than guess.
- `format` tokens (`objectid`, `date-time`, `decimal128`, `binary`) are a shared
  vocabulary with downstream consumers (Spark/Arrow schema converters); don't
  rename them.
- The tool streams via `bson.decode_file_iter` and must stay memory-bounded for
  large files — `--sample` uses a reservoir, not a full load.

## Origin

Extracted from the [`mdbspark`](https://github.com/buzzm/mdbspark) demo; the
`x-precision`/`x-scale` vocabulary is consumed there by Spark `DecimalType` and
Arrow `decimal128` converters.
