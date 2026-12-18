"""Joins map-report.csv (what Firebird lacks) with api-fields.csv (what the API returns) into resolve.suggested.json.

A suggestion for every erp_raw column that Firebird lacks and no rule covers:
  the API returns it  -> {"carry": true, "verify": true} (keep the stored value; "api": true is the alternative if it
                         must follow edits: that costs one API call per edited document)
  the API does not    -> {"drop": true} (nothing fills it anywhere)
It never edits firebird_map.json: a person reads it, copies what is right into the map, and runs --check-map.

    uv run python firebird-sync/resolve_suggest.py --report map-report.csv --api api-fields.csv
"""

import argparse
import csv
import json
import sys


def suggest(report_rows, api_rows):
    """{table: {column: {"suggest": rule, "why": text}}} from the two CSVs' rows (lists of dicts)."""
    api = {}
    for r in api_rows:
        api.setdefault(r["table"], set()).add(r["field"])
    out = {}
    for r in report_rows:
        for col in r["missing_no_rule"].split():
            if r["table"] not in api:
                out.setdefault(r["table"], {})[col] = {"suggest": None, "why": "no API sample for this table: run api_sample.py"}
            elif col in api[r["table"]]:
                out.setdefault(r["table"], {})[col] = {"suggest": {"carry": True, "verify": True},
                                                       "why": "the API returns it, Firebird does not; alternative: {\"api\": true}"}
            else:
                out.setdefault(r["table"], {})[col] = {"suggest": {"drop": True}, "why": "neither Firebird nor the API has it"}
    return out


def main(argv=None):
    p = argparse.ArgumentParser(description="resolve.suggested.json from map-report.csv and api-fields.csv", allow_abbrev=False)
    p.add_argument("--report", default="map-report.csv")
    p.add_argument("--api", default="api-fields.csv")
    p.add_argument("--out", default="resolve.suggested.json")
    a = p.parse_args(argv)
    with open(a.report, newline="", encoding="utf-8") as f, open(a.api, newline="", encoding="utf-8") as g:
        res = suggest(list(csv.DictReader(f)), list(csv.DictReader(g)))
    with open(a.out, "w", encoding="utf-8") as f:
        json.dump(res, f, indent=1, sort_keys=True)
    print(f"wrote {a.out}: {sum(map(len, res.values()))} suggestions in {len(res)} tables (the map is not changed)")
    return 0


if __name__ == "__main__":
    sys.exit(main())
