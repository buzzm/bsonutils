# bsonutils

Standalone utilities for turning **BSON** into an honest, full-fidelity
**JSON Schema** (draft 2020-12) — no MongoDB server, no Spark, no Arrow, no
heavyweight dependencies. Just `bson` (from `pymongo`) and the standard library.

## Why

Most "infer a schema from your data" tools flatten or lie. They collapse
polymorphic fields to a wide sparse object, drop BSON's rich types, or — the
classic — emit `Decimal128` as a `double` and quietly destroy your money.
`bson2schema` doesn't:

- **Real polymorphism.** When a field takes different shapes across documents
  (the textbook case: an `details` sub-document that's one thing for electronics
  and another for food), it emits a genuine `anyOf` union of the observed shapes,
  not a flattened superset. `anyOf` is the safe default over `oneOf`: without
  per-branch discriminators, `oneOf`'s exactly-one semantics would reject the
  very data the schema was inferred from.

- **BSON types survive as `format` annotations.** `type:"string"` plus
  `format:` `objectid` / `date-time` / `decimal128` / `binary`, so an ObjectId
  stays an ObjectId and a datetime stays a datetime through the round trip.

- **Decimal128 precision & scale are *observed*, never assumed.** Decimal128
  stores an exponent *per value*, so a field has only a *maximum* scale — and
  the only way to know it is to look at every value. `bson2schema` accumulates
  `x-precision` / `x-scale` during the traversal it already does for
  polymorphism, and **fails loudly** when `max_int_digits + max_scale` exceeds 38
  (those digits can legitimately come from different documents). Under any
  sampling mode it **withholds** the annotations entirely, because a sampled
  maximum is only a lower bound — a lie by omission is worse than no answer.

The `x-precision` / `x-scale` extension keys are the point of this tool. Consumers
that build a typed schema (Spark `DecimalType`, Arrow `decimal128`, a DDL
generator) read them and get the exact width the data actually needs, falling
back to a conservative default only when they're absent.

## Usage

```bash
# Infer a schema to stdout
./bson2schema.py --in data.bson

# Write it to a file, give it a title
./bson2schema.py --in data.bson --out data.bson.jsch --title orders

# Assess only the first N docs (fast; withholds decimal annotations)
./bson2schema.py --in data.bson --first 1000

# Reservoir-sample N docs, or each doc with probability P%
./bson2schema.py --in data.bson --sample 5000 --seed 42
./bson2schema.py --in data.bson --samplePercent 10 --seed 42

# Mark fields present in every assessed doc as "required"
./bson2schema.py --in data.bson --useRequired

# Emit enum for low-cardinality string fields (<= N distinct values)
./bson2schema.py --in data.bson --useEnum 12

# oneOf instead of anyOf for unions (rarely what you want — see above)
./bson2schema.py --in data.bson --union oneOf
```

Full-file assessment (the default, no sampling flag) is the only mode that emits
`x-precision` / `x-scale`, since only a full pass can prove a maximum.

## Testing the decimal path

`gen_decimal_test.py` emits small BSON files of Decimal128 edge cases — the
precision/scale accumulator, the cross-document width combination, and the
`> 38` overflow that must fail. Ordinary uniform-scale data can't exercise any
of it.

```bash
./gen_decimal_test.py --out /tmp/dec.bson                    # default: --case mixed
./bson2schema.py --in /tmp/dec.bson             # observe accumulated precision/scale
./bson2schema.py --in /tmp/dec.bson --first 2   # annotations withheld under sampling
./gen_decimal_test.py --case overflow --out /tmp/dec_overflow.bson
./bson2schema.py --in /tmp/dec_overflow.bson    # must fail: exceeds 38 digits
```

## Requirements

```bash
pip install -r requirements.txt   # just pymongo, for the bson codec
```

Python 3.9+.

## Origin

Extracted from the [`mdbspark`](https://github.com/buzzm/mdbspark) demo, where
it and the `gen_orders.py` generator both emit the same `x-precision` /
`x-scale` vocabulary that the Spark and Arrow schema converters consume.
