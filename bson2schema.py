#!/usr/bin/env python3
"""
bson2schema.py — infer a full-fidelity JSON Schema (draft 2020-12) from a BSON file.

Reads a BSON document stream (e.g. a mongodump .bson file) and reports the
*actual* shape of the data, including polymorphism. A field that takes more
than one type, or an object that appears in several distinct shapes, is emitted
as a union of the observed variants.

This is deliberately a FIDELITY tool. Unlike the hand-written .bson.jsch
sidecars (which pre-flatten the polymorphic `details` field into one superset
object so jsch_to_spark can consume it without hitting a union), bson2schema
preserves the discriminated shapes it actually sees. Reconciling that output
with jsch_to_spark's union constraints is a separate, downstream concern.

BSON scalar mapping (format tokens match those jsch_to_spark consumes):
    ObjectId    -> {"type": "string", "format": "objectid"}
    datetime    -> {"type": "string", "format": "date-time"}
    Decimal128  -> {"type": "string", "format": "decimal128",
                    "x-precision": P, "x-scale": S}
    Binary/bytes-> {"type": "string", "format": "binary"}
    bool        -> {"type": "boolean"}
    int / Int64 -> {"type": "integer"}
    float       -> {"type": "number"}
    str         -> {"type": "string"}
    null        -> {"type": "null"}          (folded into the field's union)

Decimal128 precision/scale:
    Decimal128 stores its exponent per value, so a field has no single scale --
    only a maximum, discoverable by looking at every value. The traversal already
    visits them, so each decimal128 field reports x-precision/x-scale wide enough
    for every value seen, which jsch_to_spark / jsch_to_arrow read instead of
    guessing a constant. Failure modes, all reported rather than silent:
      - max_int + max_scale > 38 exceeds what DecimalType can hold -> ValueError.
      - NaN / Infinity are legal Decimal128 but have no DecimalType -> $comment.
      - Under any sampling mode the maxima are lower bounds, not maxima, so the
        annotations are withheld and a $comment says why. Only a full scan can
        state a field's scale.

Polymorphism:
    - A field seen with >1 scalar type          -> union of the scalar schemas.
    - An object seen in several shapes           -> union of object schemas,
      grouped by subset-compatible key signature (optional fields stay within
      a branch instead of fragmenting it).
    - `--union anyOf` (default) states "at least one of these shapes was seen".
      `--union oneOf` asserts exactly-one, which is only sound when branches are
      discriminated -- pair it with --useRequired so each branch has a required
      core, otherwise objects validate against multiple branches.

Sampling (mutually exclusive; all stream via bson.decode_file_iter):
    (default)          assess every document
    --first N          assess only the first N documents (fast initial sniff)
    --sample N         reservoir-sample N documents from the whole file
    --samplePercent P  assess each document with probability P%

Inference options:
    --useRequired      a field present in every assessed occurrence of its
                       enclosing object is added to that object's "required".
    --useEnum N        a plain-string field present in every occurrence, with
                       <= N distinct values, is emitted with an "enum" list.

Usage:
    bson2schema.py --in data-202401.bson
    bson2schema.py --in data-202401.bson --first 1000 --useRequired --useEnum 8
    bson2schema.py --in data-202401.bson --sample 5000 --seed 42 --out ecomm.jsch
"""

import argparse
import datetime as dt
import itertools
import json
import os
import random
import sys

import bson
from bson import Decimal128, ObjectId
from bson.binary import Binary
from bson.int64 import Int64

__version__ = "1.0"

DRAFT_2020_12 = "https://json-schema.org/draft/2020-12/schema"


# Exact-type fast path: one hash lookup, no MRO walk, order-independent.
# Keys must be exact types -- subclasses (bool, Int64, Binary) get their own
# entries; anything not here drops to the isinstance fallback in classify().
_DISPATCH: dict[type, tuple[str, str | None]] = {
    str:         ("string", None),
    bool:        ("boolean", None),
    int:         ("integer", None),
    Int64:       ("integer", None),
    float:       ("number", None),
    dt.datetime: ("string", "date-time"),
    ObjectId:    ("string", "objectid"),
    Decimal128:  ("string", "decimal128"),
    Binary:      ("string", "binary"),
    bytes:       ("string", "binary"),
    bytearray:   ("string", "binary"),
}


def classify(v) -> tuple[str, str | None]:
    """Map a BSON scalar to (json_type, format).  Raises on unhandled types."""
    r = _DISPATCH.get(type(v))
    if r is not None:
        return r

    # Fallback for exotic subclasses that miss the exact-type table.
    # bool must precede int: bool is a subclass of int in Python.
    if isinstance(v, str):                         return ("string", None)
    if isinstance(v, bool):                        return ("boolean", None)
    if isinstance(v, int):                         return ("integer", None)  # incl. Int64
    if isinstance(v, dt.datetime):                 return ("string", "date-time")
    if isinstance(v, float):                       return ("number", None)
    if isinstance(v, ObjectId):                    return ("string", "objectid")
    if isinstance(v, Decimal128):                  return ("string", "decimal128")
    if isinstance(v, (Binary, bytes, bytearray)):  return ("string", "binary")

    raise TypeError(f"unhandled BSON scalar type {type(v).__name__}: {v!r}")


_DECIMAL_KEY = ("string", "decimal128")

MAX_DECIMAL_PRECISION = 38   # ceiling for both Spark DecimalType and pa.decimal128


def _observe_decimal(node, v: Decimal128) -> None:
    """
    Fold one Decimal128 into the node's running precision/scale maxima.

    Decimal128 carries its exponent per value, not per field: one document may
    hold 1900.11 (scale 2) and the next 1900.11987 (scale 5). Both are legal, so
    a field's scale is only knowable by looking at every value -- which is what
    this traversal already does for polymorphism. as_tuple() surfaces the raw
    coefficient and exponent losslessly, trailing zeros included.
    """
    t = v.to_decimal().as_tuple()
    if not isinstance(t.exponent, int):
        # NaN and Infinity report exponent as 'n'/'N'/'F'. Legal Decimal128,
        # but no DecimalType holds them; count and report rather than crash.
        node.dec_nonfinite += 1
        return
    node.dec_finite += 1
    # A positive exponent (1E+3) means no fractional part at all, hence the floor.
    node.dec_max_scale = max(node.dec_max_scale, -t.exponent, 0)
    node.dec_max_int = max(node.dec_max_int, len(t.digits) + t.exponent, 1)


class Branch:
    """One clustered object shape within a Node (a discriminated-union arm)."""
    __slots__ = ("keys", "n", "fields", "presence")

    def __init__(self):
        self.keys = set()      # union of keys seen across instances in this branch
        self.n = 0             # instances assigned to this branch
        self.fields = {}       # field name -> Node   (first-seen insertion order)
        self.presence = {}     # field name -> count of instances that had it


class Node:
    """Accumulates every value observed at one location across all documents."""
    __slots__ = ("n", "nulls", "scalars", "str_values", "str_overflow",
                 "arr_items", "arr_n", "branches", "obj_n",
                 "dec_max_int", "dec_max_scale", "dec_finite", "dec_nonfinite")

    def __init__(self):
        self.n = 0             # total values observed here
        self.nulls = 0         # count of BSON null
        self.scalars = {}      # (json_type, format) -> count
        self.str_values = set()   # distinct plain-string values (for --useEnum)
        self.str_overflow = False # exceeded the enum cap; stop tracking
        self.arr_items = None  # Node accumulating array element values
        self.arr_n = 0         # count of array values
        self.branches = []     # list[Branch] for object values
        self.obj_n = 0         # count of object values
        self.dec_max_int = 0      # widest integer part seen on a decimal128
        self.dec_max_scale = 0    # deepest fractional tail seen on a decimal128
        self.dec_finite = 0       # count of finite decimal128 values
        self.dec_nonfinite = 0    # count of NaN / Infinity decimal128 values


class Inferer:
    def __init__(self, union="anyOf", use_required=False, use_enum=0, title=None,
                 sampled=False):
        self.union = union
        self.use_required = use_required
        self.use_enum = use_enum        # 0 disables; otherwise max distinct kept
        self.title = title
        self.sampled = sampled          # suppresses x-precision/x-scale (see _decimal_schema)
        self.root = Node()
        self.docs = 0

    # ── accumulation ──────────────────────────────────────────────────────────
    def add(self, doc):
        self.docs += 1
        self._observe(self.root, doc)

    def _observe(self, node, v):
        node.n += 1
        if v is None:
            node.nulls += 1
            return
        if isinstance(v, dict):
            node.obj_n += 1
            keys = set(v.keys())
            b = self._pick_branch(node, keys)
            b.n += 1
            b.keys |= keys
            for name, val in v.items():
                child = b.fields.get(name)
                if child is None:
                    child = b.fields[name] = Node()
                self._observe(child, val)
                b.presence[name] = b.presence.get(name, 0) + 1
            return
        if isinstance(v, (list, tuple)):
            node.arr_n += 1
            if node.arr_items is None:
                node.arr_items = Node()
            for el in v:
                self._observe(node.arr_items, el)
            return
        key = classify(v)
        node.scalars[key] = node.scalars.get(key, 0) + 1
        if key == _DECIMAL_KEY:
            _observe_decimal(node, v)
        if self.use_enum and key == ("string", None) and not node.str_overflow:
            node.str_values.add(v)
            if len(node.str_values) > self.use_enum:
                node.str_overflow = True
                node.str_values = None   # release; this field can't be an enum

    def _pick_branch(self, node, keys):
        """Assign an object to a branch whose key set is subset-compatible."""
        for b in node.branches:
            if keys <= b.keys or b.keys <= keys:
                return b
        b = Branch()
        node.branches.append(b)
        return b

    # ── emission ──────────────────────────────────────────────────────────────
    def emit(self) -> dict:
        body = self._emit_node(self.root, "$")
        out = {
            "$schema": DRAFT_2020_12,
            "$comment": f"generated by bson2schema v{__version__} {_utc_stamp()}",
        }
        if self.title:
            out["title"] = self.title
        out.update(body)
        return out

    def _emit_node(self, node, path) -> dict:
        branches = []

        for key in sorted(node.scalars):
            jtype, fmt = key
            s = {"type": jtype}
            if fmt:
                s["format"] = fmt
            if key == _DECIMAL_KEY:
                s.update(self._decimal_schema(node, path))
            branches.append(s)

        if node.arr_n:
            arr = {"type": "array"}
            if node.arr_items is not None and node.arr_items.n > 0:
                arr["items"] = self._emit_node(node.arr_items, path + "[]")
            else:
                arr["$comment"] = "array empty in all assessed documents; item type unknown"
            branches.append(arr)

        for b in node.branches:
            branches.append(self._emit_object(b, path))

        if node.nulls:
            branches.append({"type": "null"})

        if not branches:
            return {"$comment": "no values observed"}
        if len(branches) == 1:
            return branches[0]
        return {self.union: branches}

    def _decimal_schema(self, node, path) -> dict:
        """
        Annotate a decimal128 branch with the precision/scale its values need.

        max_int and max_scale can come from different documents -- one row holds
        the widest integer part, another the deepest fraction -- so their sum can
        exceed 38 even when no single value does. That is the genuine overflow,
        and it fails here rather than silently truncating the deep-fraction rows
        downstream, consistent with the tool's fail-loudly stance elsewhere.
        """
        out = {}
        notes = []

        if node.dec_nonfinite:
            notes.append(f"{node.dec_nonfinite} non-finite value(s) (NaN/Infinity) "
                         f"observed; no DecimalType represents these")
        if not node.dec_finite:
            notes.append("no finite decimal128 values observed; precision/scale unknown")
            return {"$comment": "; ".join(notes)}

        if self.sampled:
            # A sampled max is a lower bound, not the field's real maximum:
            # emitting it would look derived while silently truncating whatever
            # the sample missed. Report and let the reader use its own default.
            notes.append(f"x-precision/x-scale omitted: sampled run saw at most "
                         f"{node.dec_max_int}+{node.dec_max_scale} digits, but "
                         f"unassessed documents may need more. Re-run a full scan "
                         f"to emit them")
            return {"$comment": "; ".join(notes)}

        precision = node.dec_max_int + node.dec_max_scale
        if precision > MAX_DECIMAL_PRECISION:
            raise ValueError(
                f"decimal128 at {path} needs {node.dec_max_int}+{node.dec_max_scale} "
                f"= {precision} digits, exceeding the {MAX_DECIMAL_PRECISION}-digit "
                f"ceiling of Spark DecimalType / pa.decimal128. No lossless mapping "
                f"exists; reduce the scale at the source or split the field."
            )
        out["x-precision"] = precision
        out["x-scale"] = node.dec_max_scale
        if notes:
            out["$comment"] = "; ".join(notes)
        return out

    def _emit_object(self, b, path) -> dict:
        props = {}
        required = []
        for name, child in b.fields.items():
            present_always = b.presence.get(name, 0) == b.n
            schema = self._emit_node(child, f"{path}.{name}")
            if (self.use_enum and present_always and self._plain_string(child)
                    and child.str_values and len(child.str_values) <= self.use_enum):
                schema = {"type": "string", "enum": sorted(child.str_values)}
            props[name] = schema
            if self.use_required and present_always:
                required.append(name)
        obj = {"type": "object", "properties": props}
        if required:
            obj["required"] = required
        return obj

    @staticmethod
    def _plain_string(node) -> bool:
        return (node.n > 0 and node.nulls == 0 and node.arr_n == 0
                and not node.branches
                and node.scalars == {("string", None): node.n})


def _utc_stamp() -> str:
    return dt.datetime.now(dt.timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def iter_docs(path, first, sample, sample_pct, seed):
    """Yield BSON documents per the selected sampling mode (streaming)."""
    rng = random.Random(seed)
    with open(path, "rb") as fh:
        it = bson.decode_file_iter(fh)
        if first is not None:
            yield from itertools.islice(it, first)
        elif sample_pct is not None:
            for d in it:
                if rng.random() * 100.0 < sample_pct:
                    yield d
        elif sample is not None:
            reservoir = []
            for i, d in enumerate(it):
                if i < sample:
                    reservoir.append(d)
                else:
                    j = rng.randint(0, i)
                    if j < sample:
                        reservoir[j] = d
            yield from reservoir
        else:
            yield from it


def parse_args(argv):
    p = argparse.ArgumentParser(
        description="Infer a full-fidelity draft 2020-12 JSON Schema from a BSON file."
    )
    p.add_argument("--in", dest="infile", required=True, metavar="FILE",
                   help="Input .bson file")
    p.add_argument("--out", default=None, metavar="FILE",
                   help="Output schema file (default: stdout)")
    p.add_argument("--title", default=None,
                   help="Schema title (default: input filename stem)")

    grp = p.add_argument_group("sampling (mutually exclusive)")
    grp.add_argument("--first", type=int, metavar="N",
                     help="Assess only the first N documents")
    grp.add_argument("--sample", type=int, metavar="N",
                     help="Reservoir-sample N documents from the whole file")
    grp.add_argument("--samplePercent", type=float, dest="sample_pct", metavar="P",
                     help="Assess each document with probability P percent")
    grp.add_argument("--seed", type=int, default=None,
                     help="RNG seed for --sample / --samplePercent")

    p.add_argument("--useRequired", action="store_true", dest="use_required",
                   help="Mark fields present in every assessed occurrence as required")
    p.add_argument("--useEnum", type=int, default=0, metavar="N", dest="use_enum",
                   help="Emit enum for present-in-every plain-string fields with <= N distinct values")
    p.add_argument("--union", choices=("anyOf", "oneOf"), default="anyOf",
                   help="Union keyword for polymorphic fields (default: anyOf)")

    args = p.parse_args(argv)

    chosen = [n for n, v in (("--first", args.first),
                             ("--sample", args.sample),
                             ("--samplePercent", args.sample_pct)) if v is not None]
    if len(chosen) > 1:
        p.error(f"sampling modes are mutually exclusive; got {', '.join(chosen)}")
    if args.use_enum < 0:
        p.error("--useEnum must be >= 0")
    return args


def main(argv=None):
    args = parse_args(argv or sys.argv[1:])

    if not os.path.exists(args.infile):
        raise SystemExit(f"input not found: {args.infile}")

    title = args.title or os.path.splitext(os.path.basename(args.infile))[0]
    sampled = any(v is not None for v in (args.first, args.sample, args.sample_pct))
    inf = Inferer(union=args.union, use_required=args.use_required,
                  use_enum=args.use_enum, title=title, sampled=sampled)

    for doc in iter_docs(args.infile, args.first, args.sample, args.sample_pct, args.seed):
        inf.add(doc)

    if inf.docs == 0:
        raise SystemExit(f"no documents assessed from {args.infile}")

    schema = inf.emit()

    out = open(args.out, "w") if args.out else sys.stdout
    try:
        json.dump(schema, out, indent=2)
        out.write("\n")
    finally:
        if args.out:
            out.close()

    print(f"Assessed {inf.docs} document(s).", file=sys.stderr)


if __name__ == "__main__":
    main()
