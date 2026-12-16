"""Store the Firebird reader's password so only THIS Windows user on THIS computer can read it (DPAPI).

Run once, in an interactive PowerShell, as the Windows user that will run the sync:
    uv run python protect_reader.py C:\\ProgramData\\AirpcSync\\reader.secret
The password is typed at a hidden prompt. It is never taken from an argument, and never printed.
The file holds only encrypted bytes; the path goes into site.json as readerSecretPath.
"""

import ctypes
import getpass
import os
import sys
import warnings


class _Blob(ctypes.Structure):
    _fields_ = [("cbData", ctypes.c_uint32), ("pbData", ctypes.POINTER(ctypes.c_char))]


def _crypt(name, data):
    if os.name != "nt":
        raise OSError("DPAPI exists on Windows only")
    buf = ctypes.create_string_buffer(data, len(data))
    src, out = _Blob(len(data), ctypes.cast(buf, ctypes.POINTER(ctypes.c_char))), _Blob()
    # both calls take (in, description, entropy, reserved, prompt, flags, out); flags 0 = this Windows user only
    if not getattr(ctypes.windll.crypt32, name)(ctypes.byref(src), None, None, None, None, 0, ctypes.byref(out)):
        raise OSError(f"{name} failed: the file was not made by this Windows user on this computer")
    try:
        return ctypes.string_at(out.pbData, out.cbData)
    finally:
        ctypes.windll.kernel32.LocalFree(out.pbData)


def protect(data):
    return _crypt("CryptProtectData", data)


def unprotect(data):
    return _crypt("CryptUnprotectData", data)


def main(argv):
    if len(argv) != 2 or not sys.stdin.isatty():
        sys.exit("Usage, in an interactive terminal: python protect_reader.py <path of the secret file>")
    with warnings.catch_warnings():
        warnings.simplefilter("error", getpass.GetPassWarning)  # no hidden prompt available = stop, never echo
        pw = getpass.getpass("Firebird reader password (hidden): ")
    if not pw:
        sys.exit("Empty password. Nothing written.")
    os.makedirs(os.path.dirname(os.path.abspath(argv[1])), exist_ok=True)
    with open(argv[1], "wb") as f:
        f.write(protect(pw.encode("utf-8")))
    print("Stored (encrypted for this Windows user). Set readerSecretPath to", argv[1])


if __name__ == "__main__":
    main(sys.argv)
