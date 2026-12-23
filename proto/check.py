"""Offline design verification. Usage: python check.py --protoc PATH_TO_PROTOC"""
import argparse
import os
from pathlib import Path
import subprocess
import tempfile

ROOT = Path(__file__).resolve().parent
JARS = [
    ("com.google.protobuf", "protobuf-java", "3.21.9"),
    ("org.apache.datasketches", "datasketches-java", "3.3.0"),
    ("org.apache.datasketches", "datasketches-memory", "2.1.0"),
    ("org.apache.kafka", "kafka-clients", "3.4.0"),
    ("org.lz4", "lz4-java", "1.8.0"),
    ("com.github.luben", "zstd-jni", "1.5.6-10"),
    ("org.slf4j", "slf4j-api", "1.7.36"),
]


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--protoc", default="protoc")
    parser.add_argument("--repo", type=Path, default=Path.home()/".m2"/"repository")
    args = parser.parse_args()
    jars = []
    for group, name, version in JARS:
        jar = args.repo / group.replace(".", "/") / name / version / f"{name}-{version}.jar"
        if not jar.is_file():
            raise SystemExit(f"Missing local test dependency: {jar}")
        jars.append(str(jar))
    with tempfile.TemporaryDirectory(prefix="flowsketch-check-") as tmp:
        cp = os.pathsep.join([tmp] + jars)
        subprocess.run([args.protoc, "-I.", f"--java_out={tmp}", f"--cpp_out={tmp}",
                        "flowsketch_v1.proto"], cwd=ROOT, check=True)
        subprocess.run(["javac", "-encoding", "UTF-8", "-cp", cp, "-d", tmp,
                        str(Path(tmp)/"flowsketch"/"v1"/"Wire.java"), "ContractCheck.java"],
                       cwd=ROOT, check=True)
        subprocess.run(["java", "-cp", cp, "ContractCheck"], cwd=ROOT, check=True)


if __name__ == "__main__":
    main()
