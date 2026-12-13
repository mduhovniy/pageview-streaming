#!/usr/bin/env bash
# Build from a committed tree. Never include working-directory state, variable files or credentials.
set -euo pipefail
umask 077
cd "$(dirname "$0")/../.."
work=$(mktemp -d)
trap 'rm -rf "$work"' EXIT
revision=$(git rev-parse --verify HEAD)
mkdir -p "$work/src" "$work/bundle"
git archive "$revision" -- Dockerfile .dockerignore pom.xml 'pageview-*/pom.xml' 'pageview-*/src/*' scripts/demo/check-lambda.py docker | tar -xf - -C "$work/src"
git archive "$revision" -- 'infra/demo/*.tf' infra/demo/.terraform.lock.hcl \
  'infra/modules/storage/*.tf' scripts/demo/verify-run.sh | tar -xf - -C "$work/bundle"
printf '%s\n' "$revision" > "$work/bundle/REVISION"
docker build --target release-jars --output "type=local,dest=$work/jars" "$work/src"
python3 "$work/src/scripts/demo/check-lambda.py" "$work/jars/pageview-monitoring-lambda.jar"
python3 - "$work" <<'PY'
from pathlib import Path
import gzip
import hashlib
import sys
import tarfile

root = Path(sys.argv[1])
jars = sorted((root / "jars").iterdir())
expected = {"pageview-generator-stream.jar", "pageview-monitoring-lambda.jar",
            "pageview-postcode-agg-stream.jar", "pageview-raw-stream.jar"}
if {jar.name for jar in jars} != expected or any(not p.is_file() or p.is_symlink() for p in jars):
    raise SystemExit("Unexpected release artifacts")
source = root / "bundle"
with (source / "SHA256SUMS").open("w") as sums:
    for jar in jars:
        sums.write(f"{hashlib.sha256(jar.read_bytes()).hexdigest()}  {jar.name}\n")
with (root / "bundle.tgz").open("wb") as raw, gzip.GzipFile(filename="", fileobj=raw, mode="wb", mtime=0) as gz:
    with tarfile.open(fileobj=gz, mode="w") as archive:
        for path in sorted(source.rglob("*")):
            if path.is_symlink():
                raise SystemExit("Release links are prohibited")
            if path.is_file():
                info = archive.gettarinfo(str(path), arcname=str(path.relative_to(source)))
                info.uid = info.gid = info.mtime = 0
                info.uname = info.gname = ""
                info.mode = 0o755 if path.suffix == ".sh" else 0o644
                with path.open("rb") as f:
                    archive.addfile(info, f)
PY
digest=$(shasum -a 256 "$work/bundle.tgz" | cut -d' ' -f1)
out="out/release/$digest"
mkdir -p out/release
if [[ -e "$out" ]]; then
  for file in "$work/bundle.tgz" "$work"/jars/*.jar; do cmp "$file" "$out/${file##*/}"; done
else
  mkdir "$out"
  cp "$work/bundle.tgz" "$work"/jars/*.jar "$out/"
fi
printf 'Revision %s\nRelease SHA-256 %s\nDirectory %s\n' "$revision" "$digest" "$out"
printf 'DEMO_MERGE_RELEASE=%s:%s\n' "$(git rev-parse "$revision^{tree}")" "$digest"
