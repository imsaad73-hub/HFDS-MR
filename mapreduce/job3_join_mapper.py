#!/usr/bin/env python3
"""Job 3b (map): tag encoded rows (E) and window-feature rows (F<role>) by transaction id."""
import argparse, sys
import common

ap = argparse.ArgumentParser()
ap.add_argument("--feat-token", default="winfeat", help="substring identifying window-feature input paths")
a = ap.parse_args()
is_feat = a.feat_token in common.input_file()
for line in sys.stdin:
    p = line.rstrip("\n").split("\t")
    if is_feat:
        print("%s\tF%s\t%s" % (p[0], p[1], "\t".join(p[2:])))
    else:
        print("%s\tE\t%s" % (p[0], "\t".join(p[1:])))
