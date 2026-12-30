"""Shared helpers for the HFDS-MR Hadoop Streaming jobs (Python 3, standard library only)."""
import csv
import os
import sys
import zlib

CAT_OFFSET = 1_000_000      # hashed categorical codes are stored as CAT_OFFSET + crc32 % HASH_SPACE
HASH_SPACE = 65536
MISSING = -1.0              # numeric code for missing values (tree models treat it as the lowest value)
META_COLS = 5               # record layout: txid, t, label, e1, e2 | numeric features ...
WINDOWS = (1, 24, 168)      # hours: 1 h, 24 h, 7 d
STATS = ("cnt", "sum", "avg", "std", "vel")
ROLES = 2                   # entity roles per transaction (sender / recipient, or card / address)
WIN_PER_ROLE = len(WINDOWS) * len(STATS)


def input_file():
    """Path of the file the current map task reads (set by Hadoop Streaming)."""
    return os.environ.get("mapreduce_map_input_file") or os.environ.get("map_input_file") or ""


def task_partition():
    v = os.environ.get("mapreduce_task_partition") or os.environ.get("mapred_task_partition") or "0"
    try:
        return int(v)
    except ValueError:
        return 0


def crc(s):
    return zlib.crc32(s.encode("utf-8")) & 0xFFFFFFFF


def hash_cat(s):
    return float(CAT_OFFSET + crc(s) % HASH_SPACE)


def encode_value(s):
    """Stateless type-aware encoding: numbers stay numbers, strings are hashed, blanks are -1."""
    s = s.strip()
    if s == "" or s.lower() in ("nan", "na", "null", "none"):
        return MISSING
    try:
        return float(s)
    except ValueError:
        return hash_cat(s)


def fmt(x):
    x = float(x)
    if x != x or x in (float("inf"), float("-inf")):      # NaN / +-inf (e.g. a raw cell "inf") -> missing code
        return str(int(MISSING))
    if x == int(x) and abs(x) < 1e15:
        return str(int(x))
    return repr(round(float(x), 6))


def read_header(path):
    with open(path, newline="") as fh:
        return next(csv.reader(fh))


def bucket_of(t):
    return int(float(t))   # hourly bucket (PaySim 'step' is already in hours)


def jhash(s):
    """Java Text.hashCode() (WritableComparator.hashBytes), used by the default Hadoop partitioner."""
    h = 1
    for b in s.encode("utf-8"):
        h = (31 * h + (b - 256 if b > 127 else b)) & 0xFFFFFFFF
    return h - (1 << 32) if h > 0x7FFFFFFF else h


def jpartition(key, n):
    return (jhash(key) & 0x7FFFFFFF) % n


def err(*a):
    print(*a, file=sys.stderr)
