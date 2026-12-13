#!/usr/bin/env python3
"""Download and checksum-verify official archives for an offline private EC2 bootstrap."""

import hashlib
from pathlib import Path
import re
from urllib.request import Request, urlopen

ROOT = Path(__file__).resolve().parents[1]
ARTIFACTS = ROOT / "artifacts"
ARTIFACTS.mkdir(exist_ok=True)


def fetch(url):
    return urlopen(Request(url, headers={"User-Agent": "cluj-traffic-demo/1.0"}), timeout=180)


def file_hash(path, algorithm):
    digest = hashlib.new(algorithm)
    with path.open("rb") as source:
        while chunk := source.read(1024 * 1024):
            digest.update(chunk)
    return digest.hexdigest()


def prepare(name, url, checksum_url, algorithm):
    with fetch(checksum_url) as response:
        checksum_text = response.read().decode()
    digits = 128 if algorithm == "sha512" else 64
    match = re.search(rf"\b([a-fA-F0-9]{{{digits}}})\b", checksum_text)
    # Apache publishes SHA512 as sixteen whitespace-separated eight-digit groups.
    if not match and algorithm == "sha512":
        groups = re.findall(r"\b[a-fA-F0-9]{8}\b", checksum_text)
        if len(groups) == 16:
            match = re.fullmatch(r"([a-fA-F0-9]{128})", "".join(groups))
    if not match:
        raise ValueError(f"No {algorithm} checksum found for {name}")
    expected = match.group(1).lower()
    path = ARTIFACTS / name
    if path.exists() and file_hash(path, algorithm) == expected:
        print(f"Already verified: {name}")
        return
    digest = hashlib.new(algorithm)
    with fetch(url) as response, path.open("wb") as output:
        while chunk := response.read(1024 * 1024):
            output.write(chunk)
            digest.update(chunk)
    if digest.hexdigest() != expected:
        path.unlink()
        raise ValueError(f"Checksum mismatch for {name}; archive removed")
    print(f"Verified {name}: {path.stat().st_size} bytes ({algorithm}={expected})")


if __name__ == "__main__":
    prepare("kafka_2.13-3.9.1.tgz",
            "https://archive.apache.org/dist/kafka/3.9.1/kafka_2.13-3.9.1.tgz",
            "https://archive.apache.org/dist/kafka/3.9.1/kafka_2.13-3.9.1.tgz.sha512", "sha512")
    prepare("corretto17.tar.gz",
            "https://corretto.aws/downloads/latest/amazon-corretto-17-x64-linux-jdk.tar.gz",
            "https://corretto.aws/downloads/latest_sha256/amazon-corretto-17-x64-linux-jdk.tar.gz", "sha256")