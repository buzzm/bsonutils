#!/usr/bin/env python3
"""
gen_decimal_test.py — emit small BSON files of Decimal128 edge cases for bson2schema.

The e-commerce data from gen_orders.py quantizes every price to cents, so its
decimal128 fields are uniformly scale 2. That makes it useless for exercising
bson2schema's precision/scale inference: a correct accumulator and a hardcoded
`return 2` are indistinguishable against it. These files vary the exponent per
value the way real Decimal128 data can.

Cases:
    mixed      (default) fields that a full scan should annotate correctly
    nonfinite  NaN / Infinity alongside finite values, and a field of only NaN
    overflow   max_int and max_scale from different documents summing past 38

Usage:
    gen_decimal_test.py --out /tmp/dec.bson
    gen_decimal_test.py --case overflow --out /tmp/dec_overflow.bson

    # expect x-precision/x-scale per field:
    bson2schema.py --in /tmp/dec.bson
    # expect the annotations withheld with a $comment:
    bson2schema.py --in /tmp/dec.bson --first 2
    # expect ValueError:
    bson2schema.py --in /tmp/dec_overflow.bson --out /dev/null
"""

import argparse
import sys

import bson
from bson import Decimal128

# Each case is a list of documents. The expectation for every field is written
# beside it, so a wrong inference is visible by reading the emitted schema
# against this file rather than by trusting the accumulator.
CASES = {
    # field           values across the 4 docs                expected annotation
    # ------------------------------------------------------------------------
    # fixed_scale     always scale 2                          x-precision 8, x-scale 2
    # varying_scale   scale 1..5, deepest in the last doc     x-precision 9, x-scale 5
    # cross_row       widest int and deepest fraction in      x-precision 12, x-scale 4
    #                 DIFFERENT docs; neither value alone
    #                 needs 12 digits
    # pos_exponent    1E+3 has exponent +3, no fraction       x-precision 4, x-scale 0
    # trailing_zeros  1900.110 keeps its trailing zero        x-precision 7, x-scale 3
    # signed          negatives must not affect digit counts  x-precision 5, x-scale 2
    "mixed": [
        {
            "fixed_scale":    Decimal128("1234.56"),
            "varying_scale":  Decimal128("1.5"),
            "cross_row":      Decimal128("12345678.9"),    # 8 int digits, scale 1
            "pos_exponent":   Decimal128("1E+3"),
            "trailing_zeros": Decimal128("1900.110"),
            "signed":         Decimal128("-12.50"),
        },
        {
            "fixed_scale":    Decimal128("0.01"),
            "varying_scale":  Decimal128("1.25"),
            "cross_row":      Decimal128("1.2345"),        # 1 int digit, scale 4
            "pos_exponent":   Decimal128("5"),
            "trailing_zeros": Decimal128("0.5"),
            "signed":         Decimal128("999.99"),
        },
        {
            "fixed_scale":    Decimal128("999999.99"),     # widest: 6+2
            "varying_scale":  Decimal128("3.14159"),       # deepest: scale 5
            "cross_row":      Decimal128("42.5"),
            "pos_exponent":   Decimal128("1E+2"),
            "trailing_zeros": Decimal128("12.000"),
            "signed":         Decimal128("-0.05"),
        },
        {
            "fixed_scale":    Decimal128("50.00"),
            "varying_scale":  Decimal128("2718.2"),        # widest: 4 int digits
            "cross_row":      Decimal128("500.25"),
            "pos_exponent":   Decimal128("0"),
            "trailing_zeros": Decimal128("7.25"),
            "signed":         Decimal128("-100.00"),
        },
    ],

    # some_nan: finite values carry the precision/scale; the NaN and Infinity are
    #   counted and reported in a $comment but must not crash the traversal.
    # all_nan: no finite value at all, so no precision/scale can be stated.
    "nonfinite": [
        {"some_nan": Decimal128("123.45"), "all_nan": Decimal128("NaN")},
        {"some_nan": Decimal128("NaN"),    "all_nan": Decimal128("NaN")},
        {"some_nan": Decimal128("Infinity"), "all_nan": Decimal128("-NaN")},
        {"some_nan": Decimal128("-Infinity"), "all_nan": Decimal128("NaN")},
        {"some_nan": Decimal128("6.789"),  "all_nan": Decimal128("NaN")},
    ],

    # 30 integer digits in one doc, 15 fractional digits in another. No single
    # value needs more than 38 digits; the field does. Must raise, not clamp.
    "overflow": [
        {"too_wide": Decimal128("1" * 30)},
        {"too_wide": Decimal128("0." + "1" * 15)},
    ],
}


def main(argv=None):
    p = argparse.ArgumentParser(
        description="Emit BSON files of Decimal128 edge cases for bson2schema."
    )
    p.add_argument("--case", choices=sorted(CASES), default="mixed",
                   help="Which edge-case set to emit (default: mixed)")
    p.add_argument("--out", required=True, metavar="FILE",
                   help="Output .bson file")
    args = p.parse_args(argv or sys.argv[1:])

    docs = CASES[args.case]
    with open(args.out, "wb") as fh:
        for doc in docs:
            fh.write(bson.encode(doc))

    print(f"Wrote {len(docs)} document(s) of case {args.case!r} to {args.out}",
          file=sys.stderr)


if __name__ == "__main__":
    main()
