#!/usr/bin/env python3
"""Training-prep job (reduce): sum class counts, pass samples through."""
import sys
c = {}
for line in sys.stdin:
    p = line.rstrip("\n").split("\t")
    if p[0] == "C":
        c[p[1]] = c.get(p[1], 0) + int(p[2])
    else:
        print(line.rstrip("\n"))
for k, v in c.items():
    print("C\t%s\t%d" % (k, v))
