"""Shows how LASTMODIFIED of ONE sales order is stored, so the DBA's answer for marker_epoch_tz can be checked.

Run:  python marker_probe.py --config site.json --docno <DOCNO>

Reads Firebird only: two SELECTs (SL_SO by DOCNO, SL_SODTL by that DOCKEY) after the usual connection checks of fb_source, with the same
config, the same stored reader secret and the same allowLiveRead check as firebird_sync.py. Writes nothing, prints business values of
this one document (DOCNO, keys, the marker numbers) and no credentials.
"""

import argparse
import datetime as dt
import os
import sys

import firebird_sync as fs
from fb_source import Source, Stop

HERE = os.path.dirname(os.path.abspath(__file__))
EPOCH = dt.datetime(1970, 1, 1, tzinfo=dt.UTC)
MARKERS = ("LASTMODIFIED", "UPDATECOUNT")


def decode(v):
    """[(label, text)]: the raw value read as Unix seconds (UTC, UTC+8) and as Unix milliseconds (UTC)."""
    if isinstance(v, bool) or not isinstance(v, int | float):
        return [("not a number", "not decoded")]
    out = []
    for label, delta, tz in (("Unix seconds, UTC", dt.timedelta(seconds=v), dt.UTC),
                             ("Unix seconds, shown at UTC+8", dt.timedelta(seconds=v), dt.timezone(dt.timedelta(hours=8))),
                             ("Unix milliseconds, UTC", dt.timedelta(milliseconds=v), dt.UTC)):
        try:
            out.append((label, (EPOCH + delta).astimezone(tz).isoformat(sep=" ", timespec="milliseconds")))
        except (OverflowError, ValueError):
            out.append((label, "out of range"))
    return out


def select(cur, sql, param):
    cur.execute(sql, [param])
    names = [d[0].strip().upper() for d in cur.description]
    return [dict(zip(names, row, strict=True)) for row in cur.fetchall()], names


def probe(cur, docno, say, now=None):
    say(f"local PC time now: {(now or dt.datetime.now()).astimezone().isoformat(sep=' ', timespec='seconds')}")
    heads, _ = select(cur, "SELECT * FROM SL_SO WHERE DOCNO = ?", docno)
    if not heads:
        say(f"SL_SO: no row with DOCNO {docno!r}")
        return 1
    say(f"SL_SO rows with this DOCNO: {len(heads)}")
    for h in heads:
        for c in ("DOCKEY", "DOCNO", "UPDATECOUNT"):
            say(f"{c}: {h[c]!r}" if c in h else f"{c}: (no such column in SL_SO)")
        if "LASTMODIFIED" not in h:
            say("LASTMODIFIED: (no such column in SL_SO)")
        else:
            say(f"LASTMODIFIED raw: {h['LASTMODIFIED']!r}")
            for label, text in decode(h["LASTMODIFIED"]):
                say(f"   as {label}: {text}")
        lines, lcols = select(cur, "SELECT * FROM SL_SODTL WHERE DOCKEY = ?", h["DOCKEY"])
        have = [m for m in MARKERS if m in lcols]
        say(f"SL_SODTL lines of DOCKEY {h['DOCKEY']!r}: {len(lines)}" + ("" if have else "; no marker on lines"))
        for r in lines:
            say(f"   DTLKEY {r.get('DTLKEY')!r}" + "".join(f", {m} {r[m]!r}" for m in have))
    return 0


def main(argv=None, opener=None):
    p = argparse.ArgumentParser(description="Read one sales order's LASTMODIFIED from Firebird. Reads only.", allow_abbrev=False)
    p.add_argument("--config", default=os.path.join(HERE, "site.json"), help="site.json (default: next to this file)")
    p.add_argument("--docno", required=True, help="DOCNO of a sales order")
    a = p.parse_args(argv)
    cfg = fs.load_config(a.config)
    if cfg["allowLiveRead"] is not True:
        sys.exit("allowLiveRead is not true in the config: this computer is not cleared to read Firebird.")
    src = None
    try:
        src = Source(cfg, opener)
        with src.session() as s:
            return probe(s.cur, a.docno, print)
    except Stop as ex:
        sys.exit(f"STOPPED: {ex}")
    finally:
        if src:
            src.close()


if __name__ == "__main__":
    sys.exit(main())
