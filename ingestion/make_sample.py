"""Build the small development sample: tests/sample/sample.csv.

Owner: Malak (data acquisition).

Keeps only rows where Product == "Debt collection" and writes the first N matching
rows (default 5,000) with the original CFPB header, unchanged.

Usage:
    python ingestion/make_sample.py                         # stream from the CFPB URL
    python ingestion/make_sample.py data/complaints.csv.zip # use a local ZIP
    python ingestion/make_sample.py data/complaints.csv     # or a local CSV
    python ingestion/make_sample.py --rows 1000 --out /tmp/s.csv

Why streaming? The full ZIP is large (hundreds of MB compressed, several GB
uncompressed). Python's ``zipfile`` needs a seekable file because the ZIP index
sits at the END of the archive. Instead we read the ZIP's first *local file
header* (at the start), then inflate the CSV on the fly and stop downloading as
soon as we have enough matching rows - only a few MB are transferred.

Only the Python standard library is used, so this runs on the host or in the
pipeline container.
"""

from __future__ import annotations

import argparse
import csv
import io
import os
import struct
import sys
import urllib.error
import urllib.request
import zipfile
import zlib
from pathlib import Path

DEFAULT_URL = os.getenv(
    "CFPB_ZIP_URL", "https://files.consumerfinance.gov/ccdb/complaints.csv.zip"
)
DEFAULT_PRODUCT = os.getenv("CFPB_PRODUCT", "Debt collection")
DEFAULT_OUT = Path(__file__).resolve().parents[1] / "tests" / "sample" / "sample.csv"

LOCAL_FILE_HEADER_SIG = b"PK\x03\x04"
CHUNK = 1 << 16

# Some CSV fields (complaint narratives) are long.
csv.field_size_limit(min(sys.maxsize, 2**31 - 1))


class ZipStreamReader(io.RawIOBase):
    """Read-only stream of the FIRST member of a ZIP archive arriving over a
    non-seekable byte stream (e.g. an HTTP response)."""

    def __init__(self, raw):
        super().__init__()
        self._raw = raw
        header = self._read_exact(30)
        if header[:4] != LOCAL_FILE_HEADER_SIG:
            raise ValueError("Not a ZIP stream (missing local file header signature)")
        (_, _, _flags, method, _, _, _, _, _, name_len, extra_len) = struct.unpack(
            "<4sHHHHHIIIHH", header
        )
        self.member_name = self._read_exact(name_len).decode("utf-8", "replace")
        self._read_exact(extra_len)
        if method == 8:
            self._inflater = zlib.decompressobj(-15)  # raw deflate
        elif method == 0:
            self._inflater = None  # stored (uncompressed)
        else:
            raise ValueError(
                f"Unsupported ZIP compression method {method}; "
                "download the ZIP and pass a local path instead."
            )
        self._buffer = b""
        self._eof = False

    def _read_exact(self, n: int) -> bytes:
        data = b""
        while len(data) < n:
            chunk = self._raw.read(n - len(data))
            if not chunk:
                raise EOFError("Unexpected end of ZIP stream")
            data += chunk
        return data

    def readable(self) -> bool:
        return True

    def readinto(self, b) -> int:
        while not self._buffer and not self._eof:
            compressed = self._raw.read(CHUNK)
            if not compressed:
                self._eof = True
                if self._inflater is not None:
                    self._buffer = self._inflater.flush()
                break
            if self._inflater is None:
                self._buffer = compressed
            else:
                self._buffer = self._inflater.decompress(compressed)
                if self._inflater.eof:  # end of the first member
                    self._eof = True
        n = min(len(b), len(self._buffer))
        b[:n] = self._buffer[:n]
        self._buffer = self._buffer[n:]
        return n


def open_csv_text(source: str):
    """Return (text_stream, description) for a URL, local ZIP or local CSV."""
    if source.startswith(("http://", "https://")):
        request = urllib.request.Request(source, headers={"User-Agent": "cfpb-sample-builder/0.1"})
        response = urllib.request.urlopen(request, timeout=60)  # noqa: S310 (fixed https URL)
        reader = ZipStreamReader(response)
        raw = io.BufferedReader(reader, buffer_size=CHUNK)
        return io.TextIOWrapper(raw, encoding="utf-8", newline=""), f"{source} -> {reader.member_name}"
    path = Path(source)
    if path.suffix.lower() == ".zip":
        archive = zipfile.ZipFile(path)
        member = next(n for n in archive.namelist() if n.lower().endswith(".csv"))
        return io.TextIOWrapper(archive.open(member), encoding="utf-8", newline=""), f"{path} -> {member}"
    return open(path, encoding="utf-8", newline=""), str(path)


def build_sample(source: str, out_path: Path, rows: int, product: str) -> tuple[int, int]:
    """Write the first `rows` rows whose Product equals `product`.

    Returns (rows_written, rows_scanned).
    """
    text, description = open_csv_text(source)
    print(f"Reading {description}")
    out_path.parent.mkdir(parents=True, exist_ok=True)
    written = scanned = 0
    with text, open(out_path, "w", encoding="utf-8", newline="") as out:
        reader = csv.reader(text)
        header = next(reader)
        product_idx = header.index("Product")
        writer = csv.writer(out, lineterminator="\n")
        writer.writerow(header)
        for record in reader:
            scanned += 1
            if len(record) == len(header) and record[product_idx] == product:
                writer.writerow(record)
                written += 1
                if written >= rows:
                    break
            if scanned % 100_000 == 0:
                print(f"  scanned {scanned:,} rows, kept {written:,}")
    return written, scanned


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    parser.add_argument("source", nargs="?", default=DEFAULT_URL,
                        help="URL or local path to complaints.csv.zip / complaints.csv")
    parser.add_argument("--rows", type=int, default=5000, help="number of matching rows to keep")
    parser.add_argument("--product", default=DEFAULT_PRODUCT, help='Product filter (default "Debt collection")')
    parser.add_argument("--out", type=Path, default=DEFAULT_OUT, help="output CSV path")
    args = parser.parse_args(argv)

    try:
        written, scanned = build_sample(args.source, args.out, args.rows, args.product)
    except urllib.error.HTTPError as exc:
        print(
            f"ERROR: download refused (HTTP {exc.code}) for {args.source}.\n"
            "Download complaints.csv.zip manually (browser) into data/ and run:\n"
            "    make sample ZIP=data/complaints.csv.zip\n"
            "or, offline, generate the synthetic sample:\n"
            "    python ingestion/make_synthetic_sample.py",
            file=sys.stderr,
        )
        return 2
    print(f"Wrote {written:,} '{args.product}' rows (scanned {scanned:,}) to {args.out}")
    if written < args.rows:
        print(f"WARNING: only {written} matching rows found (wanted {args.rows}).", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
