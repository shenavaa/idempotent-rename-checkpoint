# SPDX-License-Identifier: MIT-0
"""Stage only the publishable outputs of a successful Maven build; print the POM version."""

import hashlib
from pathlib import Path
import re
import shutil
import sys
import xml.etree.ElementTree as ET
import zipfile


def stage(root, dest):
    pom = root / "pom.xml"
    project = ET.parse(pom).getroot()
    ns = {"m": "http://maven.apache.org/POM/4.0.0"}
    group = project.findtext("m:groupId", namespaces=ns)
    artifact = project.findtext("m:artifactId", namespaces=ns)
    version = project.findtext("m:version", namespaces=ns)
    if (group, artifact) != ("com.example.idempotentfs", "idempotent-rename-checkpoint"):
        raise ValueError("Unexpected Maven coordinates; review the publication workflow")
    if not re.fullmatch(r"[0-9]+\.[0-9]+\.[0-9]+(?:-[0-9A-Za-z]+(?:[.-][0-9A-Za-z]+)*)?", version or ""):
        raise ValueError("Expected a literal major.minor.patch version, optionally with a qualifier")

    prefix = f"META-INF/maven/{group}/{artifact}/"
    package = "com/example/idempotentfs/spark/"
    inputs = [pom]
    for classifier, required in [("", "IdempotentRenameCheckpointFileManager"), ("-pilot", "pilot/MultiClientPilot")]:
        jar = root / "target" / f"{artifact}-{version}{classifier}.jar"
        with zipfile.ZipFile(jar) as archive:
            if archive.testzip() or archive.read("META-INF/LICENSE") != (root / "LICENSE").read_bytes():
                raise ValueError(f"Invalid JAR or license: {jar.name}")
            if archive.read(prefix + "pom.xml") != pom.read_bytes():
                raise ValueError(f"Embedded POM does not match the project: {jar.name}")
            entries = [entry.filename for entry in archive.infolist() if not entry.is_dir()]
            names = set(entries)
            if len(names) != len(entries):
                raise ValueError(f"Duplicate JAR entry: {jar.name}")
            metadata = {"META-INF/LICENSE", "META-INF/MANIFEST.MF", prefix + "pom.xml", prefix + "pom.properties"}
            for name in names - metadata:
                if not (name.startswith(package) and name.endswith(".class")
                        and "Test" not in name.rsplit("/", 1)[-1] and ("/pilot/" in name) == bool(classifier)):
                    raise ValueError(f"Unexpected entry in {jar.name}: {name}")
            if package + required + ".class" not in names:
                raise ValueError(f"Expected class missing from {jar.name}: {required}")
        inputs.append(jar)

    dest.mkdir()  # Never add files to an existing bundle.
    checksums = []
    for source in inputs:
        file = dest / source.name
        shutil.copyfile(source, file)
        checksums.append(f"{hashlib.sha256(file.read_bytes()).hexdigest()}  {file.name}\n")
    (dest / "SHA256SUMS").write_text("".join(checksums), encoding="ascii")
    return version


if __name__ == "__main__":
    if len(sys.argv) != 2:
        sys.exit("usage: stage-maven-package.py NEW_BUNDLE_DIRECTORY")
    print(stage(Path(__file__).resolve().parents[1], Path(sys.argv[1])))
