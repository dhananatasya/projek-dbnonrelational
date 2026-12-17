"""Dataset verification and optional Kaggle download helper.

Dataset: eCommerce Events History in Cosmetics Shop (REES46)
Source: https://www.kaggle.com/datasets/mkechinov/ecommerce-events-history-in-cosmetics-shop
Original Publisher: REES46 Marketing Platform (https://rees46.com/)
License: Public / Open Dataset with Attribution (CC0 / Kaggle Dataset Terms;
         cite REES46 Marketing Platform as original data provider).
"""

from __future__ import annotations

import argparse
import hashlib
import shutil
import subprocess
import sys
from pathlib import Path

EXPECTED_FILES = [
    "2019-Oct.csv",
    "2019-Nov.csv",
    "2019-Dec.csv",
    "2020-Jan.csv",
    "2020-Feb.csv",
]
KAGGLE_DATASET = "mkechinov/ecommerce-events-history-in-cosmetics-shop"


def sha256_file(path: Path, chunk_size: int = 8 * 1024 * 1024) -> str:
    """Compute SHA-256 hex digest of a file without loading it entirely into RAM."""
    digest = hashlib.sha256()
    with path.open("rb") as fh:
        while chunk := fh.read(chunk_size):
            digest.update(chunk)
    return digest.hexdigest()


def verify_local_files(root_dir: Path, compute_hash: bool = False) -> list[str]:
    """Check which monthly CSV files exist locally and report their sizes."""
    missing: list[str] = []
    print(f"Checking dataset files in: {root_dir}")
    for filename in EXPECTED_FILES:
        file_path = root_dir / filename
        if not file_path.exists():
            missing.append(filename)
            print(f"  [MISSING] {filename}")
            continue
        size_mb = file_path.stat().st_size / (1024 * 1024)
        extra = f" | sha256={sha256_file(file_path)}" if compute_hash else ""
        print(f"  [OK]      {filename:14s} | {size_mb:7.2f} MB{extra}")
    return missing


def download_from_kaggle(root_dir: Path) -> None:
    """Download dataset using Kaggle CLI if credentials (~/.kaggle/kaggle.json) exist."""
    kaggle_bin = shutil.which("kaggle")
    if not kaggle_bin:
        print(
            "Kaggle CLI not found. Install it with `pip install kaggle` and place "
            "`kaggle.json` in ~/.kaggle/ before using --download.",
            file=sys.stderr,
        )
        sys.exit(1)

    cmd = [
        kaggle_bin,
        "datasets",
        "download",
        "-d",
        KAGGLE_DATASET,
        "-p",
        str(root_dir),
        "--unzip",
    ]
    print("Running:", " ".join(cmd))
    subprocess.run(cmd, check=True)


def main() -> None:
    parser = argparse.ArgumentParser(description="Verify or download REES46 cosmetics e-commerce CSV files.")
    parser.add_argument("--dir", type=Path, default=Path("."), help="Workspace directory containing CSV files.")
    parser.add_argument("--hash", action="store_true", help="Compute SHA-256 checksums for present CSV files.")
    parser.add_argument("--download", action="store_true", help="Download missing files via Kaggle CLI.")
    args = parser.parse_args()

    missing = verify_local_files(args.dir.resolve(), compute_hash=args.hash)
    if missing and args.download:
        download_from_kaggle(args.dir.resolve())
        verify_local_files(args.dir.resolve(), compute_hash=args.hash)
    elif missing:
        print(f"\nMissing files: {missing}. Run with --download if Kaggle CLI is configured.")


if __name__ == "__main__":
    main()
