#!/usr/bin/env python3
"""Identity reducer: drop the shuffle key so every reducer output file is one clean partition."""
import sys
for line in sys.stdin:
    sys.stdout.write(line.split("\t", 1)[1])
