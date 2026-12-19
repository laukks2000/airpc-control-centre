"""Reads from Firebird. The pilot's safeguards, unchanged, checked on every connection:
non-admin reader, role NONE, READ_ONLY, exact database path, encrypted TCP, UTF8, Srp256/Srp.

Each read is one short connection with one READ ONLY SNAPSHOT transaction (lock_timeout 0), always rolled back and
closed before the caller touches Azure. Table and column names come only from the validated map, never from outside.
The password is never in an argument, a log line or an error message.
"""

import getpass
import ntpath
import os
import re
import struct
import sys
import warnings
from contextlib import contextmanager
from pathlib import Path

from fb_map import IDENT, erp_column, fb_column, forbidden

CHECK = """SELECT CURRENT_USER, CURRENT_ROLE,
    RDB$GET_CONTEXT('SYSTEM','READ_ONLY'),
    RDB$GET_CONTEXT('SYSTEM','DB_NAME'),
    RDB$GET_CONTEXT('SYSTEM','NETWORK_PROTOCOL'),
    RDB$GET_CONTEXT('SYSTEM','WIRE_ENCRYPTED')
    FROM RDB$DATABASE"""
IN_LIST = 500  # keys per IN (...)
BLOBS = """SELECT TRIM(RF.RDB$FIELD_NAME) FROM RDB$RELATION_FIELDS RF
    JOIN RDB$FIELDS F ON F.RDB$FIELD_NAME = RF.RDB$FIELD_SOURCE
    WHERE F.RDB$FIELD_TYPE = 261 AND TRIM(RF.RDB$RELATION_NAME) = ?"""  # 261 = BLOB, any sub type


class RawBlob(bytes):
    """A BLOB's bytes exactly as stored, never decoded: the API returns them base64-encoded (trailing NUL included)."""


class Stop(Exception):
    """A message that is safe to print: no rows, no credentials."""


def require(ok, explanation):
    if not ok:
        raise Stop(explanation)


def check_login(user):
    require(re.fullmatch(r"[A-Z][A-Z0-9_$]{0,30}", user) is not None
            and user not in {"SYSDBA", "PUBLIC", "ADMIN", "RDB$ADMIN"},
            "Use the dedicated, non-admin Firebird reader issued by the DBA.")


def validate_connection(row, user, database):
    identity, role, readonly, db_name, protocol, encrypted = row
    require(identity.strip() == user and role.strip() == "NONE",
            "Unexpected login or active role. Ask the DBA to verify the reader.")
    require(readonly == "TRUE", "Read-only check failed. Nothing read.")
    require(db_name and ntpath.normcase(db_name) == ntpath.normcase(database),
            "Database path mismatch. Verify the company database.")
    require(protocol in ("TCPv4", "TCPv6") and encrypted == "TRUE",
            "Encrypted Firebird TCP connection was not confirmed. Contact IT.")


def load_client():
    from firebird.driver import driver_config, get_api

    require(os.name == "nt" and struct.calcsize("P") == 8, "Use 64-bit Python on Windows.")
    root = Path(os.environ.get("ProgramFiles", r"C:\Program Files")) / "Firebird"
    path = next((p for p in (root / f"Firebird_{v}_0" / "fbclient.dll" for v in (3, 4, 5)) if p.is_file()), None)
    require(path is not None, "The 64-bit Firebird client is not in its standard Program Files folder.")
    driver_config.fb_client_library.value = str(path)
    driver_config.db_defaults.timeout.value = 10
    get_api()


def reader_password(secret_path):
    """The stored (DPAPI) password, else a hidden prompt on a terminal, else stop."""
    if secret_path and os.path.exists(secret_path):
        import protect_reader

        with open(secret_path, "rb") as f:
            return protect_reader.unprotect(f.read()).decode("utf-8")
    require(sys.stdin.isatty(), "No stored reader password (readerSecretPath) and no terminal to ask on.")
    with warnings.catch_warnings():
        warnings.simplefilter("error", getpass.GetPassWarning)
        pw = getpass.getpass("Firebird reader password (hidden): ")
    require(bool(pw), "Empty password. No connection attempted.")
    return pw


class Source:
    """`opener()` -> (connection, transaction parameters). Tests give a fake one; the real one is below."""

    def __init__(self, cfg, opener=None):
        self.user = cfg["readerUser"].strip().upper()
        check_login(self.user)
        self.database = cfg["firebirdDatabase"]
        self.target = f"{cfg['firebirdHost']}/{cfg.get('firebirdPort', 3050)}:{self.database}"
        self.secret_path = cfg.get("readerSecretPath")
        self._pw = None
        self._open = opener or self._real_open

    def _real_open(self):
        from firebird.driver import Isolation, TraAccessMode, connect, tpb

        if self._pw is None:
            load_client()
            self._pw = reader_password(self.secret_path)
        con = connect(self.target, user=self.user, password=self._pw, charset="UTF8", auth_plugin_list="Srp256,Srp")
        return con, tpb(Isolation.SNAPSHOT, lock_timeout=0, access_mode=TraAccessMode.READ)

    def close(self):
        self._pw = None

    @contextmanager
    def session(self):
        con, params = self._open()
        try:
            con.begin(params)  # READ ONLY before any SELECT
            cur = con.cursor()
            try:
                cur.execute(CHECK)
                validate_connection(cur.fetchone(), self.user, self.database)
                yield Session(cur)
            finally:
                cur.close()
        finally:
            try:
                con.rollback()
            finally:
                con.close()


class Session:
    def __init__(self, cur):
        self.cur = cur
        self._blobs = {}

    def blob_columns(self, entry):
        """The table's BLOB columns (erp_raw names), from Firebird's own column list (RDB$ metadata, read once per connection)."""
        t = entry["firebird_table"]
        if t not in self._blobs:
            self.cur.execute(BLOBS, [t])
            self._blobs[t] = {erp_column(entry, str(r[0]).strip().upper()) for r in self.cur.fetchall()}
        return self._blobs[t]

    def _rows(self, entry, sql, params=()):
        blobs = self.blob_columns(entry)  # before the data query: one cursor
        self.cur.execute(sql, list(params))
        names = [erp_column(entry, d[0].strip().upper()) for d in self.cur.description]
        # `hidden` = dropped Firebird columns a derive rule reads: read here, left out of the output by build()
        gone = ({erp_column(entry, c) for c in entry["drop"]} - entry["hidden"]) | entry["unwritten"]
        # a BLOB may arrive as a stream: read it now, while the transaction is open, and keep its bytes (a driver that
        # decodes a text BLOB gives text: it goes back to the UTF-8 bytes it came from)
        return [{n: (self._value(v, n in blobs)) for n, v in zip(names, row, strict=True) if n not in gone}
                for row in self.cur.fetchall()]

    @staticmethod
    def _value(v, is_blob):
        if hasattr(v, "read"):
            v = v.read()
        if is_blob and v is not None:
            return RawBlob(v.encode("utf-8") if isinstance(v, str) else v)
        return v

    def now(self):
        """The server's clock: a naive datetime in the server's local time."""
        self.cur.execute("SELECT CURRENT_TIMESTAMP FROM RDB$DATABASE")
        return self.cur.fetchone()[0]

    def columns(self, entry):
        """Firebird's column names for the table (a zero-row query: needs only SELECT on the table)."""
        self.cur.execute(f"SELECT FIRST 0 * FROM {entry['firebird_table']}")
        return [d[0].strip().upper() for d in self.cur.description]

    def header_page(self, entry, after, n):
        """The next n rows by key, after `after` (None = from the start)."""
        k = fb_column(entry, entry["key"])
        conds, p = ([f"{k} > ?"], [after]) if after is not None else ([], [])
        fsql, fp = row_filter(entry)
        conds, p = conds + fsql, p + fp
        where = f" WHERE {' AND '.join(conds)}" if conds else ""
        return self._rows(entry, f"SELECT FIRST {int(n)} * FROM {entry['firebird_table']}{where} ORDER BY {k}", p)

    def window_page(self, entry, lo, hi, cursor, n):
        """Rows with lo <= marker < hi, in (marker, key) order, after `cursor` = (marker, key) of the last row seen."""
        m, k = entry["marker"], fb_column(entry, entry["key"])
        fsql, fp = row_filter(entry)
        sql, p = f"SELECT FIRST {int(n)} * FROM {entry['firebird_table']} WHERE {m} >= ? AND {m} < ?", [lo, hi]
        if cursor:
            sql += f" AND ({m} > ? OR ({m} = ? AND {k} > ?))"
            p += [cursor[0], cursor[0], cursor[1]]
        return self._rows(entry, "".join([sql, *(f" AND {c}" for c in fsql), f" ORDER BY {m}, {k}"]), p + fp)

    def dated_page(self, entry, since, after, n):
        """Rows dated `since` or later, by key (the recent documents whose lines are re-read)."""
        k, d = fb_column(entry, entry["key"]), fb_column(entry, entry["date_column"])
        fsql, fp = row_filter(entry)
        sql, p = f"SELECT FIRST {int(n)} * FROM {entry['firebird_table']} WHERE {d} >= ?", [since]
        if after is not None:
            sql += f" AND {k} > ?"
            p.append(after)
        return self._rows(entry, "".join([sql, *(f" AND {c}" for c in fsql), f" ORDER BY {k}"]), p + fp)

    def lines(self, entry, parent_keys):
        """ALL lines of these parents."""
        pc = fb_column(entry, entry["parent"]["column"])
        order = pc + (f", {fb_column(entry, entry['key'])}" if entry["key"] else "")
        fsql, fp = row_filter(entry)
        out = []
        for i in range(0, len(parent_keys), IN_LIST):
            part = parent_keys[i : i + IN_LIST]
            where = " AND ".join([f"{pc} IN ({','.join('?' * len(part))})", *fsql])
            out += self._rows(entry, f"SELECT * FROM {entry['firebird_table']} WHERE {where} ORDER BY {order}", part + fp)
        return out


    def lookup(self, rule, wanted):
        """{match values tuple: [value, ...]} from a resolve.lookup table, in this same snapshot, for the `wanted` tuples.

        The table and columns come from the validated map (never a user, password or registration table); the query
        is an IN list on the first match column, the other match columns are compared here.
        """
        t, cols, value = rule["firebird_table"], list(rule["match"]), rule["value"]
        require(all(IDENT.fullmatch(x) for x in [t, value, *cols]) and not forbidden(t), f"lookup {t}: not allowed")
        first, out = sorted({w[0] for w in wanted}, key=str), {}
        for i in range(0, len(first), IN_LIST):
            part = first[i : i + IN_LIST]
            self.cur.execute(f"SELECT {', '.join(cols)}, {value} FROM {t} WHERE {cols[0]} IN ({','.join('?' * len(part))})", part)
            for row in self.cur.fetchall():
                row = [v.read() if hasattr(v, "read") else v for v in row]
                out.setdefault(tuple(norm_match(v) for v in row[:-1]), []).append(row[-1])
        return out


def row_filter(entry):
    """([SQL conditions], [parameters]) of the table's map `filter` (rows of a Firebird table shared by two endpoints). The column name is a
    validated Firebird name; the values are always parameters, never part of the SQL text. A TODO value is never read."""
    f = entry.get("filter")
    if not f:
        return [], []
    vals = f["in"] if "in" in f else [f["equals"]]
    require(IDENT.fullmatch(f["column"]) is not None and "TODO" not in vals,
            f"{entry['firebird_table']}: the filter value is still TODO in the map. Nothing read.")
    return ([f"{f['column']} = ?"] if "equals" in f else [f"{f['column']} IN ({','.join('?' * len(vals))})"]), list(vals)


def norm_match(v):
    """A value as it is compared in a lookup: text without CHAR padding, bytes decoded."""
    if isinstance(v, bytes):
        v = v.decode("utf-8", "replace")
    return v.rstrip(" ") if isinstance(v, str) else v
