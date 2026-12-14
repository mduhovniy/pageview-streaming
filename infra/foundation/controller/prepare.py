"""Stage a self-contained Lambda package. No credentials or AWS calls are needed."""
from pathlib import Path
import os
import shutil
import subprocess
import sys
import tempfile


def main():
    source = Path(__file__).resolve().parent
    output = source.parent / ".build" / "controller"
    output.parent.mkdir(exist_ok=True)
    with tempfile.TemporaryDirectory(dir=output.parent) as work:
        stage = Path(work) / "package"
        subprocess.run([
            sys.executable, "-I", "-m", "pip", "--isolated", "install",
            "--disable-pip-version-check", "--no-compile", "--only-binary=:all:",
            "--require-hashes", "--ignore-installed", "--target", str(stage),
            "-r", str(source / "requirements.txt"),
        ], check=True)
        # The jmespath CLI launcher embeds the build machine's interpreter path.
        if (stage / "bin").is_dir():
            shutil.rmtree(stage / "bin")
        for name in ("controller.py", "checks.py", "requirements.txt"):
            shutil.copyfile(source / name, stage / name)

        # Validate the staged SDK in isolation. The runtime SDK can predate ListSnapshots.
        os.environ["AWS_EC2_METADATA_DISABLED"] = "true"
        sys.dont_write_bytecode = True
        sys.path.insert(0, str(stage))
        import boto3
        from botocore import UNSIGNED
        from botocore.config import Config
        client = boto3.client("kinesisanalyticsv2", region_name="eu-west-1",
                              config=Config(signature_version=UNSIGNED))
        client.get_paginator("list_snapshots")
        if output.exists():
            shutil.rmtree(output)
        stage.rename(output)
    print(f"Staged Boto3 {boto3.__version__} with Flink snapshot pagination")


if __name__ == "__main__":
    main()
