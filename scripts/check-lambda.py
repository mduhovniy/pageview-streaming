"""Fail the build if the deployment archive will exceed Lambda's quota or cannot run on arm64."""
from pathlib import Path
import sys
from zipfile import ZipFile

LIMIT = 250 * 1024 * 1024
NATIVE = "libduckdb_java.so_linux_arm64"


def verify(path):
    with ZipFile(path) as jar:
        files = jar.infolist()
        expanded = sum(entry.file_size for entry in files)
        if expanded > LIMIT:
            raise SystemExit(f"Unpacked Lambda JAR exceeds {LIMIT} bytes by {expanded - LIMIT} bytes")
        if [f.filename for f in files if "libduckdb_java" in f.filename] != [NATIVE]:
            raise SystemExit("Expected exactly one Linux arm64 DuckDB library")
        with jar.open(NATIVE) as binary:
            header = binary.read(20)
            if header[:6] != b"\x7fELF\x02\x01" or int.from_bytes(header[18:20], "little") != 183:
                raise SystemExit("DuckDB native library must be an AArch64 ELF binary")
        for handler in ("MonitorHandler", "DashboardHandler"):
            jar.getinfo(f"io/pageview/monitoring/aws/{handler}.class")
    print(f"Lambda JAR {path.stat().st_size:,} bytes compressed, {expanded:,} unpacked, "
          f"{LIMIT - expanded:,} remaining before layers")


if __name__ == "__main__":
    if len(sys.argv) != 2:
        raise SystemExit("Provide one Lambda deployment JAR")
    verify(Path(sys.argv[1]))
