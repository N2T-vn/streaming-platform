"""Build the two CloudShell bundles: build/agristream-msk.zip and build/agristream-kafka-ec2.zip.

    python tools/build_bundles.py            # from the repository root, Windows or Linux

Each bundle holds:
  app.tar.gz                    code for the Spark EC2 (services, compose file, reference data)
  infra/aws/terraform/<arch>/   the Terraform root of that architecture, plus modules/ and scripts/
  cloudbench/                   the experiment harness (standard library + boto3)
  services/replayer/generator.py  payload generator used by cloudbench
  activate.sh, README.txt
No data, no .terraform, no state, no tfvars, no certificates, no .env.
Text files are written with LF line endings so a Windows checkout still runs on Linux.
After building, each zip is unpacked in a temporary folder and `python -m cloudbench.bench --help`
and `scenarios` are run from there to prove the bundle works.
"""

from __future__ import annotations

import io
import os
import subprocess
import sys
import tarfile
import tempfile
import time
import zipfile
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
BUILD = ROOT / "build"
ARCHITECTURES = ("msk", "kafka-ec2")

APP_PATHS = ["services", "infra/docker-compose.yml", "infra/scripts", "data/reference", "data/sample", "schemas", "tests/expected",
             ".env.example", "Makefile"]
SKIP_PARTS = {"__pycache__", ".pytest_cache", "node_modules", ".venv", "venv", "instance", ".terraform", "results"}
SKIP_SUFFIXES = {".pyc", ".pem", ".key", ".crt", ".csr", ".tfstate", ".tfvars", ".zip", ".gz", ".png", ".jpg"}
SKIP_NAMES = {".env", "terraform.tfstate.backup"}
TEXT_SUFFIXES = {".py", ".sh", ".tf", ".yml", ".yaml", ".json", ".md", ".txt", ".conf", ".properties", ".html", ".js",
                 ".css", ".example", ".jsonl", ".cfg", ".toml", ".ini", ""}

ACTIVATE = """\
# Run at the start of every CloudShell session:   source ~/agristream-{arch}/activate.sh
export AGRI_ARCH={arch}
export AGRI_HOME="$(cd "$(dirname "${{BASH_SOURCE[0]}}")" && pwd)"
export PATH="$HOME/bin:$PATH"
# Provider plugins (~600 MB) stay out of the 1 GB home directory; /tmp is wiped on restart -> run tf init again.
export TF_DATA_DIR=/tmp/tf-{arch}
export TF_ROOT="$AGRI_HOME/infra/aws/terraform/{arch}"
tf() {{ terraform -chdir="$TF_ROOT" "$@"; }}
bench() {{ (cd "$AGRI_HOME" && python3 -m cloudbench.bench "$@"); }}
cd "$AGRI_HOME"
if [ ! -d "$TF_DATA_DIR/providers" ]; then echo "agristream-{arch}: plugins not installed in this session -> run: tf init"; fi
"""

README = """\
AgriStream - architecture {arch} - CloudShell bundle (built {built})

Full guide: docs/cloud-experiments.md in the repository.

  mkdir -p ~/agristream-{arch} && cd ~/agristream-{arch} && unzip -oq ~/agristream-{arch}.zip
  bash infra/aws/terraform/scripts/install-terraform.sh
  source activate.sh
  bash infra/aws/terraform/scripts/make-csr.sh ~/agristream-certs DT-TMU-01 DT-CLA-02
  tf init && tf apply
  bench precheck
  tmux new -A -s run
  bench suite
  bench report
  zip -qr ~/results-{arch}.zip results
  tf destroy
"""


def wanted(path: Path) -> bool:
    rel = path.relative_to(ROOT)
    if any(part in SKIP_PARTS for part in rel.parts) or path.name in SKIP_NAMES:
        return False
    if path.name.startswith(".env") and path.name != ".env.example":
        return False
    return path.suffix not in SKIP_SUFFIXES


def files_under(rel: str) -> list[Path]:
    path = ROOT / rel
    if path.is_file():
        return [path] if wanted(path) else []
    return sorted(p for p in path.rglob("*") if p.is_file() and wanted(p))


def content(path: Path) -> bytes:
    data = path.read_bytes()
    if (path.suffix in TEXT_SUFFIXES or path.name in ("Dockerfile", "Makefile")) and b"\0" not in data[:1024]:
        data = data.replace(b"\r\n", b"\n")
    return data


def mode(path: Path) -> int:
    return 0o755 if path.suffix == ".sh" else 0o644


def build_app_tar(target: Path) -> int:
    count = 0
    with tarfile.open(target, "w:gz") as tar:
        for rel in APP_PATHS:
            for path in files_under(rel):
                data = content(path)
                info = tarfile.TarInfo(path.relative_to(ROOT).as_posix())
                info.size, info.mode, info.mtime = len(data), mode(path), int(time.time())
                tar.addfile(info, io.BytesIO(data))
                count += 1
    return count


def add(zf: zipfile.ZipFile, name: str, data: bytes, executable: bool = False) -> None:
    info = zipfile.ZipInfo(name, date_time=time.localtime()[:6])
    info.compress_type = zipfile.ZIP_DEFLATED
    info.external_attr = ((0o755 if executable else 0o644) | 0o100000) << 16
    zf.writestr(info, data)


def build_bundle(arch: str, app_tar: Path) -> Path:
    target = BUILD / f"agristream-{arch}.zip"
    built = time.strftime("%Y-%m-%d %H:%M")
    tf = "infra/aws/terraform"
    with zipfile.ZipFile(target, "w") as zf:
        add(zf, "app.tar.gz", app_tar.read_bytes())
        add(zf, "activate.sh", ACTIVATE.format(arch=arch).encode(), executable=True)
        add(zf, "README.txt", README.format(arch=arch, built=built).encode())
        for rel in (f"{tf}/{arch}", f"{tf}/modules", f"{tf}/scripts", "cloudbench", "services/replayer/generator.py"):
            for path in files_under(rel):
                name = path.relative_to(ROOT).as_posix()
                if "/tests/" in f"/{name}":
                    continue
                add(zf, name, content(path), executable=path.suffix == ".sh")
    return target


def smoke_test(bundle: Path) -> None:
    with tempfile.TemporaryDirectory() as tmp:
        with zipfile.ZipFile(bundle) as zf:
            zf.extractall(tmp)
        env = {**os.environ, "AGRI_ARCH": bundle.stem.replace("agristream-", "")}
        for args in (["--help"], ["scenarios"]):
            proc = subprocess.run([sys.executable, "-m", "cloudbench.bench", *args], cwd=tmp, env=env,
                                  capture_output=True, text=True)
            if proc.returncode != 0:
                raise SystemExit(f"{bundle.name}: cloudbench {' '.join(args)} failed:\n{proc.stderr}")
        names = set(zipfile.ZipFile(bundle).namelist())
        arch = env["AGRI_ARCH"]
        for required in (f"infra/aws/terraform/{arch}/main.tf", "infra/aws/terraform/modules/spark-ec2/main.tf",
                         "infra/aws/terraform/scripts/spark-ec2.sh", "cloudbench/bench.py", "app.tar.gz", "activate.sh"):
            if required not in names:
                raise SystemExit(f"{bundle.name}: {required} missing")
        other = "kafka-ec2" if arch == "msk" else "msk"
        if any(name.startswith(f"infra/aws/terraform/{other}/") for name in names):
            raise SystemExit(f"{bundle.name}: contains the other architecture")
        with tarfile.open(Path(tmp) / "app.tar.gz") as tar:
            members = set(tar.getnames())
        for required in ("infra/docker-compose.yml", "services/spark-jobs/b2_region_daily.py", "services/web-api/app/bench_verify.py",
                         "data/reference/farms.json", ".env.example"):
            if required not in members:
                raise SystemExit(f"{bundle.name}: app.tar.gz lacks {required}")
        if any(Path(name).name == ".env" or name.endswith((".pem", ".key")) for name in members | names):
            raise SystemExit(f"{bundle.name}: a secret file slipped in")


def main() -> int:
    BUILD.mkdir(exist_ok=True)
    app_tar = BUILD / "app.tar.gz"
    count = build_app_tar(app_tar)
    print(f"app.tar.gz: {count} files, {app_tar.stat().st_size / 1e6:.1f} MB")
    for arch in ARCHITECTURES:
        bundle = build_bundle(arch, app_tar)
        smoke_test(bundle)
        print(f"{bundle.relative_to(ROOT)}: {bundle.stat().st_size / 1e6:.1f} MB, unpacked and `cloudbench --help` ok")
    return 0


if __name__ == "__main__":
    sys.exit(main())
