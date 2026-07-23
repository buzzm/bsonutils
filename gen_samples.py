#!/usr/bin/env python3
"""
gen_samples.py — emit large BSON files of realistic records for timing bson2schema.

Where gen_decimal_test.py makes a handful of hand-picked edge cases, this makes
*volume*: N instances of a record so you can answer "how fast does bson2schema
grok 1m records? 10m?". Two record shapes with mixed BSON datatypes:

    small   6 flat scalar fields (ObjectId, str, int, float, datetime, bool).
    big     ~13 fields including substructures -- a nested sub-document
            (shipping), a category sub-document (details), and an array of
            sub-documents (items) -- plus Int64 and Decimal128 (varying scale,
            so the full-scan decimal path does real work).

Polymorphism is a SEPARATE axis from record shape, toggled by --poly, so you can
time the two independently: --case picks size, --poly picks shape-variety. Off
(the default) every document of a case is one uniform shape, which measures raw
decode + walk with nothing to cluster. On, the union / branch / null / optional
code paths get exercised:

    small --poly   one scalar-union field (qty int|str) + one optional field.
    big   --poly   code       int in some docs, string in others -> scalar union
                   shipped_at datetime or null                    -> null union
                   details    5 category sub-doc shapes           -> anyOf of 5
                   coupon      present in only ~30% of docs        -> optional

The polymorphism is bounded (details has exactly 5 mutually non-subset shapes;
the root stays one subset-compatible branch), so branch counts don't explode and
timing stays representative rather than pathological.

Values come from a seeded RNG, so a given --seed/--count/--case/--poly is
reproducible. Documents stream out through a buffer that flushes every few MiB,
so 10m records stay memory-bounded rather than building the whole file in RAM.

Usage:
    # size axis: uniform big vs uniform small, same N
    gen_samples.py --case small --count 1000000  --out /tmp/small_1m.bson
    gen_samples.py --case big   --count 1000000  --out /tmp/big_1m.bson

    # polymorphism axis: same case + N, with and without variation -> A/B the
    # cost of the branch / union path in isolation
    gen_samples.py --case big --count 1000000 --out /tmp/uniform.bson
    gen_samples.py --case big --count 1000000 --poly --out /tmp/poly.bson

    time ./bson2schema.py --in /tmp/uniform.bson
    time ./bson2schema.py --in /tmp/poly.bson
"""

import argparse
import datetime as dt
import random
import sys
import time

import bson
from bson import Decimal128, ObjectId
from bson.int64 import Int64

# Flush the encode buffer to disk once it reaches this size. Batching whole-file
# writes this way avoids one write() syscall per document at 10m-record scale.
FLUSH_BYTES = 8 << 20  # 8 MiB

_EPOCH = dt.datetime(2020, 1, 1, tzinfo=dt.timezone.utc)
_SPAN_SECONDS = 5 * 365 * 24 * 3600  # ~5 years

STATUSES = ("new", "processing", "shipped", "delivered", "cancelled")
TAGS = ("sale", "clearance", "featured", "backorder", "gift", "fragile")
CITIES = ("Newark", "Austin", "Fresno", "Tulsa", "Boise", "Akron", "Reno")
AUTHORS = ("Okafor", "Ramos", "Chen", "Delgado", "Novak")
SIZES = ("S", "M", "L", "XL")
COLORS = ("black", "white", "navy", "olive", "crimson")
MATERIALS = ("cotton", "wool", "nylon", "denim")
COUPONS = ("SAVE10", "FREESHIP", "VIP20", "WELCOME")
NOTES = ("leave at door", "call on arrival", "gift wrap", "fragile")


def _random_dt(rng):
    return _EPOCH + dt.timedelta(seconds=rng.randint(0, _SPAN_SECONDS))


def _random_decimal(rng, max_int_digits):
    """A Decimal128 with a value-dependent scale, so the decimal accumulator
    sees a genuine range of scales rather than a constant."""
    int_part = rng.randint(0, 10 ** rng.randint(1, max_int_digits) - 1)
    scale = rng.randint(0, 4)
    if scale == 0:
        return Decimal128(str(int_part))
    frac = rng.randint(0, 10 ** scale - 1)
    return Decimal128(f"{int_part}.{frac:0{scale}d}")


def _poly_details(rng):
    """One of 5 category-specific sub-document shapes. Each carries a key found
    in no other (voltage / calories / pages / size / weight_kg), so no shape is a
    subset of another and bson2schema clusters them into 5 distinct anyOf arms."""
    cat = rng.randrange(5)
    if cat == 0:
        return {"voltage": rng.choice((110, 220)), "wireless": rng.random() < 0.5}
    if cat == 1:
        return {"calories": rng.randint(0, 900), "organic": rng.random() < 0.3,
                "expires": _random_dt(rng)}
    if cat == 2:
        return {"pages": rng.randint(1, 1200), "author": rng.choice(AUTHORS)}
    if cat == 3:
        return {"size": rng.choice(SIZES), "color": rng.choice(COLORS),
                "material": rng.choice(MATERIALS)}
    return {"weight_kg": round(rng.uniform(0.1, 25.0), 2),
            "cordless": rng.random() < 0.5, "warranty_years": rng.randint(1, 5)}


def small_record(rng, i, poly):
    """6 flat scalar fields, mixed types. --poly adds a scalar union + optional."""
    doc = {
        "_id":     ObjectId(),
        "sku":     f"SKU-{rng.randint(0, 999999):06d}",
        "qty":     rng.randint(1, 1000),
        "price":   round(rng.uniform(1.0, 9999.99), 2),
        "created": _random_dt(rng),
        "active":  rng.random() < 0.8,
    }
    if poly:
        if rng.random() < 0.3:
            doc["qty"] = f"BULK-{rng.randint(1, 99)}"   # scalar union: int|str
        if rng.random() < 0.3:
            doc["note"] = rng.choice(NOTES)             # optional field
    return doc


def big_record(rng, i, poly):
    """~13 fields including substructures. --poly turns the uniform details/code/
    shipped_at into unions and adds an optional coupon (see module docstring)."""
    doc = {
        "_id":         ObjectId(),
        "order_no":    f"ORD-{i:09d}",
        "customer_id": Int64(rng.randint(1, 10_000_000)),
        "code":        rng.randint(1000, 9999),
        "status":      rng.choice(STATUSES),
        "total":       _random_decimal(rng, 6),
        "created":     _random_dt(rng),
        "shipped_at":  _random_dt(rng),
        "priority":    rng.random() < 0.1,
        "tags":        list(rng.sample(TAGS, rng.randint(0, 3))),
        "shipping": {
            "city":      rng.choice(CITIES),
            "zip":       f"{rng.randint(10000, 99999)}",
            "expedited": rng.random() < 0.2,
        },
        # details is a single uniform shape unless --poly picks one of 5.
        "details": _poly_details(rng) if poly else {
            "sku_class": rng.choice(("A", "B", "C")),
            "restock":   rng.random() < 0.5,
        },
        "items": [
            {
                "sku":   f"SKU-{rng.randint(0, 999999):06d}",
                "qty":   rng.randint(1, 10),
                "price": _random_decimal(rng, 3),
            }
            for _ in range(rng.randint(1, 4))
        ],
    }
    if poly:
        if rng.random() < 0.4:
            doc["code"] = f"C-{rng.randint(1000, 9999)}"   # scalar union: int|str
        if rng.random() < 0.3:
            doc["shipped_at"] = None                        # null union
        if rng.random() < 0.3:
            doc["coupon"] = rng.choice(COUPONS)             # optional field
    return doc


GENERATORS = {"small": small_record, "big": big_record}


def main(argv=None):
    p = argparse.ArgumentParser(
        description="Emit large BSON files of mixed-type records for timing bson2schema."
    )
    p.add_argument("--case", choices=sorted(GENERATORS), default="small",
                   help="Record shape to emit (default: small)")
    p.add_argument("--count", "-n", type=int, default=1000, metavar="N",
                   help="Number of records to write (default: 1000)")
    p.add_argument("--poly", action="store_true",
                   help="Add polymorphism (unions, optional/null fields, anyOf "
                        "sub-shapes) so the clustering paths are exercised")
    p.add_argument("--out", required=True, metavar="FILE",
                   help="Output .bson file")
    p.add_argument("--seed", type=int, default=None,
                   help="RNG seed for reproducible output")
    args = p.parse_args(argv or sys.argv[1:])

    if args.count < 1:
        p.error("--count must be >= 1")

    gen = GENERATORS[args.case]
    rng = random.Random(args.seed)
    poly = args.poly
    encode = bson.encode

    buf = bytearray()
    total_bytes = 0
    start = time.perf_counter()
    with open(args.out, "wb") as fh:
        for i in range(args.count):
            buf += encode(gen(rng, i, poly))
            if len(buf) >= FLUSH_BYTES:
                fh.write(buf)
                total_bytes += len(buf)
                buf.clear()
        if buf:
            fh.write(buf)
            total_bytes += len(buf)

    elapsed = time.perf_counter() - start
    rate = args.count / elapsed if elapsed else float("inf")
    label = f"{args.case}{'+poly' if poly else ''}"
    print(f"Wrote {args.count} {label!r} document(s), "
          f"{total_bytes / 1e6:.1f} MB, in {elapsed:.2f}s "
          f"({rate:,.0f} docs/s) to {args.out}", file=sys.stderr)


if __name__ == "__main__":
    main()
