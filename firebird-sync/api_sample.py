"""Which fields does the ERP API return? One GET per endpoint, field NAMES only, written to api-fields.csv.

For the developer Mac, never the server: it calls the ERP API. It uses the key in the macOS Keychain (service from
--service), pauses between calls, and stops at once on the ERP's connection-limit or out-of-memory answer.
~70 GETs in total, far below the ERP's ~2,700-request limit. resolve_suggest.py then joins this with map-report.csv.

    uv run python firebird-sync/api_sample.py --host https://... --region ... --service-name ... --service <keychain service>

(--host, --region and --service-name are the ERP API's, as in engine/customer.py; they are not secrets.)
"""

import argparse
import csv
import os
import sys
import time

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, HERE)

import erp_api
import erp_core as ec


def names_of(rec, spec):
    """[(erp_raw table, field name)] of one record: its own fields, and the fields of each child list it carries."""
    out = [(spec["table"], k) for k in rec if k not in spec["children"]]
    for cn, c in spec["children"].items():
        kids = rec.get(cn)
        if isinstance(kids, list) and kids and isinstance(kids[0], dict):
            out += [(c["table"], k) for k in kids[0]]
    return out


def sample(client, catalog, only=None, pause=2.0, say=print):
    """[(endpoint, table, field)] for every non-report endpoint (or `only`), one GET each. Returns (rows, stopped text)."""
    rows = []
    for ep, spec in sorted(catalog.items()):
        if spec["kind"] == "report" or (only and ep not in only):
            continue
        time.sleep(pause)
        try:
            got = erp_api.records_of(client.get(f"/{ep}", {"offset": 0}))
        except erp_api.ErpConnectionLimit as e:
            return rows, f"stopped at /{ep}: {str(e)[:200]}"
        except erp_api.ErpApiError as e:
            say(f"   /{ep}: {str(e)[:120]} (skipped)")
            continue
        if got:
            rows += [(ep, tb, f) for tb, f in names_of(got[0], spec)]
        else:
            say(f"   /{ep}: no records, nothing to sample")
    return rows, None


def main(argv=None):
    p = argparse.ArgumentParser(description="ERP API field names, one GET per endpoint -> api-fields.csv", allow_abbrev=False)
    p.add_argument("--host", required=True)
    p.add_argument("--region", required=True)
    p.add_argument("--service-name", required=True, help="the API's SigV4 service name")
    p.add_argument("--service", required=True, help="macOS Keychain service holding access_key and secret_key")
    p.add_argument("--tables", default="", help="comma list of endpoints (default: all)")
    p.add_argument("--pause", type=float, default=2.0)
    p.add_argument("--out", default="api-fields.csv")
    a = p.parse_args(argv)
    client = erp_api.client_from({"erpApiHost": a.host, "erpApiRegion": a.region, "erpApiService": a.service_name,
                                  "erpKeychainService": a.service, "pauseSeconds": 0})
    rows, stopped = sample(client, ec.load_catalog(), {x.strip() for x in a.tables.split(",") if x.strip()}, a.pause)
    with open(a.out, "w", newline="", encoding="utf-8") as f:
        w = csv.writer(f)
        w.writerow(["endpoint", "table", "field"])
        w.writerows(rows)
    print(f"wrote {a.out}: {len(rows)} field names" + (f"\nSTOPPED EARLY: {stopped}" if stopped else ""))
    return 1 if stopped else 0


if __name__ == "__main__":
    sys.exit(main())
