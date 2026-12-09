#!/usr/bin/env python3
# Licensed to the Apache Software Foundation (ASF) under one
# or more contributor license agreements. See the NOTICE file
# distributed with this work for additional information
# regarding copyright ownership. The ASF licenses this file
# to you under the Apache License, Version 2.0 (the
# "License"); you may not use this file except in compliance
# with the License. You may obtain a copy of the License at
#
# https://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing,
# software distributed under the License is distributed on an
# "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
# KIND, either express or implied. See the License for the
# specific language governing permissions and limitations
# under the License.

"""Prepare, verify and publish the ADH Paimon Maven reactor from a release tag."""

import argparse
from contextlib import ExitStack, contextmanager, nullcontext
import base64
import hashlib
import json
import os
from pathlib import Path
import re
import shutil
import subprocess
import sys
import tempfile
from urllib.error import HTTPError
from urllib.request import Request, urlopen
import xml.etree.ElementTree as ET
import zipfile


GROUP = "org.apache.paimon"
REPOSITORY = "https://maven.pkg.github.com/arenadata/paimon/"
DEPLOY = "org.apache.maven.plugins:maven-deploy-plugin:3.1.4:deploy-file"
# Common coordinates are taken from their first reactor (Flink 1 / Hive 2).
FLINK1 = [f"paimon-flink-1.{n}" for n in range(16, 21)]
FLINK2 = [f"paimon-flink-2.{n}" for n in range(3)]
SPARK3 = [f"paimon-spark-3.{n}" for n in range(2, 6)]
SPARK4 = [f"paimon-spark-4.{n}_2.13" for n in range(3)]
# Apache publishes the shared Scala 2.13 library and test helper from the Spark 4 reactor.
SPARK4_SHARED = {"paimon-spark-common_2.13", "paimon-spark-ut_2.13"}
STAGES = [
    (8, "flink1,spark3,!paimon-iceberg", []),
    # This ADH Flink JAR contains Java 21 classes; adh-flink2 keeps Paimon at release 11.
    (21, "flink2,spark3,adh-flink2", ["paimon-flink-2.2"]),
    (11, "flink2,spark3,paimon-iceberg", FLINK2[:2] + ["paimon-iceberg"]),
    (17, "flink1,spark3,scala-2.13", [a + "_2.13" for a in SPARK3]),
    (17, "flink1,spark4", SPARK4),
]
REQUIRED = set(FLINK1 + FLINK2 + SPARK4 + [a + s for a in SPARK3 for s in ("_2.12", "_2.13")])
REQUIRED.update(("paimon-hive-catalog", "paimon-bundle", "paimon-s3", "paimon-oss", "paimon-iceberg"))
SAFE = re.compile(r"[A-Za-z0-9][A-Za-z0-9_.-]*")


# Use the RED OS 8 glibc baseline.
VECTOR_REPO = "https://github.com/apache/paimon-vector-index.git"
RUST_IMAGE = "rust:1.100.1-bookworm@sha256:e8e9a26557403bec5a37ba8b0c3f57ec0992f984ade7dee820071ab418a86b85"
JNI = {"paimon-vector-jni": "libpaimon_vindex_jni.so", "paimon-tantivy-jni": "libtantivy_jni.so"}


def vector_revision():
    workflow = Path(".github/workflows/utcase-vector-index.yml").read_text()
    revisions = re.findall(re.escape(VECTOR_REPO) + r"\s+([0-9a-f]{40})\s*$", workflow, re.M)
    require(len(revisions) == 1, "The tagged Vector CI must pin one paimon-vector-index commit")
    return revisions[0]


def build_jni(output):
    output.mkdir(parents=True, exist_ok=True)
    with tempfile.TemporaryDirectory(prefix="paimon-rust-") as tmp:
        work = Path(tmp)
        vector = work / "vector"
        subprocess.run(["git", "init", "-q", str(vector)], check=True)
        subprocess.run(["git", "-C", str(vector), "fetch", "--depth=1", VECTOR_REPO, vector_revision()], check=True)
        subprocess.run(["git", "-C", str(vector), "checkout", "-q", "--detach", "FETCH_HEAD"], check=True)
        shutil.copytree("paimon-tantivy/paimon-tantivy-jni/rust", work / "tantivy",
                        ignore=shutil.ignore_patterns("target", "Cargo.lock"))
        if (output / "tantivy-Cargo.lock").exists():
            shutil.copy(output / "tantivy-Cargo.lock", work / "tantivy/Cargo.lock")
        cmd = ["docker", "run", "--rm", "--platform=linux/amd64", "--user", f"{os.getuid()}:{os.getgid()}",
               "-e", "HOME=/work", "-e", "CARGO_HOME=/work/.cargo", "-v", f"{work}:/work",
               "-w", "/work", RUST_IMAGE, "bash", "-ec",
               "cargo build --locked --release --manifest-path vector/Cargo.toml -p paimon-vindex-jni\n"
               "test -f tantivy/Cargo.lock || cargo generate-lockfile --manifest-path tantivy/Cargo.toml\n"
               "cargo build --locked --release --manifest-path tantivy/Cargo.toml"]
        subprocess.run(cmd, check=True)
        shutil.copy(work / "tantivy/Cargo.lock", output / "tantivy-Cargo.lock")
        for name, lib in JNI.items():
            module = name.split("-")[1]
            shutil.copy(work / module / "target/release" / lib, output / lib)


@contextmanager
def jni_resources(output):
    build_jni(output)
    with ExitStack() as cleanup:
        for name, lib in JNI.items():
            module = name.rsplit("-", 1)[0]
            target = Path(module, name, "src/main/resources/native/linux-amd64", lib)
            require(not target.exists(), f"Use a clean checkout: {target} already exists")
            target.parent.mkdir(parents=True, exist_ok=True)
            cleanup.callback(target.unlink, missing_ok=True)
            shutil.copy(output / lib, target)
        yield


def require(condition, message):
    if not condition:
        raise ValueError(message)


def digest(stream):
    h = hashlib.sha256()
    for chunk in iter(lambda: stream.read(1024 * 1024), b""):
        h.update(chunk)
    return h.hexdigest()


def git(*args):
    return subprocess.check_output(["git", *args], text=True).strip()


def maven(settings):
    return [os.environ.get("MVN", "mvn"), "-B", "-ntp", "-s", str(settings)]


def release_artifacts():
    """Collect release coordinates from the modules and profiles in the tagged reactor."""
    profiles = {name for _, group, _ in STAGES for name in group.split(",")}
    found = set()
    todo = [Path("pom.xml")]
    visited = set()
    while todo:
        path = todo.pop()
        if path in visited:
            continue
        visited.add(path)
        pom = ET.parse(path).getroot()
        active = [pom] + [p for p in pom.findall("{*}profiles/{*}profile")
                          if p.findtext("{*}id") in profiles]
        for section in active:
            todo.extend(path.parent / m.text / "pom.xml" for m in section.findall("{*}modules/{*}module"))
        skipped = any(pl.findtext("{*}artifactId") == "maven-deploy-plugin"
                      and pl.findtext("{*}configuration/{*}skip") == "true"
                      for pl in pom.findall("{*}build/{*}plugins/{*}plugin"))
        if not skipped:
            group = pom.findtext("{*}groupId") or pom.findtext("{*}parent/{*}groupId")
            require(group == GROUP, f"Unsupported Maven group {group} in {path}")
            name = pom.findtext("{*}artifactId")
            for scala in ("2.12", "2.13"):
                found.add(name.replace("${scala.binary.version}", scala))
    return sorted(found)


def write_maven_failure_summary(summary, log, failure):
    # The summary is visible to repository readers. Extract Maven fields, never raw plugin output.
    name = r"[A-Za-z0-9_][A-Za-z0-9_.-]*"
    goal = module = None
    reported_failure = False
    details = []
    reasons = (
        "Non-parseable POM", "Malformed POM", "Non-resolvable parent POM", "Non-resolvable import POM",
        "Could not find artifact", "Could not transfer artifact", "Could not resolve dependencies", "Could not collect dependencies",
        "Could not find or load main class", "UnsupportedClassVersionError", "Unsupported class file major version",
        "invalid target release", "cannot find symbol", "Compilation failure", "Dependency convergence error",
        "There are test failures", "Connection reset", "Connection timed out", "PKIX path building failed",
        "No space left on device", "OutOfMemoryError",
    )
    with log.open(encoding="utf-8", errors="replace") as stream:
        for raw in stream:
            line = re.sub(r"\x1b\[[0-9;]*m", "", raw).strip()
            running = re.match(rf"\[INFO\] --- ({name}(?::{name})+) .*? @ ({name}) ---", line)
            if running and not reported_failure:
                goal, module = running.groups()
            if not line.startswith(("[ERROR]", "[FATAL]")):
                continue
            failed = re.search(rf"Failed to execute goal(?: ({name}(?::{name})+)(?: \([^)]*\))?)? on project ({name})\s*:", line)
            if failed:
                goal, module = failed.groups()
                reported_failure = True
            folded = line.casefold()
            for reason in reasons:
                if reason.casefold() in folded and reason not in details:
                    details.append(reason)
            for pattern, label in (
                (r"(?i)(?:status code|HTTP(?:/\d\.\d)?(?: status)?)\s*[:=]?\s*([45]\d\d)\b", "HTTP"),
                (rf"from/to ({name}) \(https?://", "Repository"),
                (rf"(?:find artifact|transfer artifact|artifact descriptor for|dependency:)\s+({name}(?::{name}){{2,5}})", "Artifact"),
                (r"\[Help \d+\] https?://cwiki\.apache\.org/confluence/display/MAVEN/([A-Za-z]+Exception)\b", "Maven error"),
                (r"(?:^|/)([\w.$-]+\.(?:java|scala|kt):\[\d+,\s*\d+\])", "Source"),
            ):
                match = re.search(pattern, line)
                if match:
                    detail = f"{label}: {match[1]}"
                    if detail not in details and len(details) < 25:
                        details.append(detail)
    with Path(summary).open("a", encoding="utf-8") as out:
        out.write(f"### Maven build failure\n\n    {failure}\n")
        if module:
            label = "Module" if reported_failure else "Last active module"
            out.write(f"    {label}: {module}\n")
        if goal:
            label = "Goal" if reported_failure else "Last active goal"
            out.write(f"    {label}: {goal}\n")
        for detail in details or ["No recognized Maven error in the log."]:
            out.write(f"    {detail}\n")


def run_stage(java, profiles, modules, settings, stage_dir, local_repo):
    home = os.environ.get(f"JAVA_HOME_{java}_X64")
    require(home, f"Set JAVA_HOME_{java}_X64 to a JDK {java} installation")
    env = {**os.environ, "JAVA_HOME": home, "PATH": home + "/bin:" + os.environ["PATH"]}
    jdk = subprocess.check_output([home + "/bin/java", "-XshowSettings:properties", "-version"],
                                  stderr=subprocess.STDOUT, text=True)
    spec = re.search(r"^\s*java\.specification\.version = (?:1\.)?(\d+)\s*$", jdk, re.M)
    require(spec and int(spec[1]) == java, f"Expected JDK {java} in {home}")
    dest = "paimon-local::" + local_repo.as_uri()
    cmd = maven(settings) + ["-Pdocs-and-source," + profiles, "-DskipTests", "-Dgpg.skip",
                             "-DaltDeploymentRepository=" + dest, "-DaltReleaseDeploymentRepository=" + dest]
    if "scala-2.13" in profiles.split(","):
        # ADH Spark 3 needs JDK 17 to read its classes. Target 8 also needs the Java 8
        # API, including sun.misc.Unsafe used by paimon-common.
        jre8 = Path(os.environ.get("JAVA_HOME_8_X64", "")) / "jre/lib"
        require((jre8 / "rt.jar").is_file(), "Set JAVA_HOME_8_X64 to a full JDK 8 installation")
        boot = os.pathsep.join(str(path) for path in sorted(jre8.glob("*.jar")))
        env["JDK_JAVAC_OPTIONS"] = f'"-Xbootclasspath:{boot}"'
        cmd += ["-Dmaven.compiler.fork=true", "-DaddScalacArgs=-release:8"]
    if modules:
        cmd += ["-pl", ",".join(":" + a for a in modules), "-am"]
    # Use Maven's deploy selection, including per-module skips, shaded POMs and attachments.
    # Every artifact goes to the temporary file repository, never the upstream distributionManagement.
    cmd += ["clean", "install", DEPLOY.rsplit(":", 1)[0] + ":deploy"]
    log = stage_dir / "maven.log"
    operation = "reactor build"
    print(f"JDK {java}: {profiles}: {', '.join(modules) or 'full reactor'}", flush=True)
    with log.open("w") as out:
        result = subprocess.run(cmd, env=env, stdout=out, stderr=subprocess.STDOUT)
        if result.returncode == 0 and "spark4" in profiles.split(","):
            # The unshaded Spark test helper inherits Scala 2.12 outside this reactor.
            # Materialize its Spark 4 / Scala 2.13 POM with Maven's effective release profile.
            flat = "target/github-packages-consumer.pom"
            helper = "paimon-spark-ut_2.13"
            operation = "Spark 4 POM flatten"
            result = subprocess.run(maven(settings) + ["-P" + profiles, "-pl", ":" + helper,
                                    "org.codehaus.mojo:flatten-maven-plugin:1.6.0:flatten",
                                    "-Dflatten.mode=ossrh", "-DupdatePomFile=false", "-DflattenedPomFilename=" + flat],
                                    env=env, stdout=out, stderr=subprocess.STDOUT)
            if result.returncode == 0:
                dest, = local_repo.glob("org/apache/paimon/" + helper + "/*/*.pom")
                shutil.copyfile(Path("paimon-spark/paimon-spark-ut") / flat, dest)
    if result.returncode:
        failure = (f"Maven stage {stage_dir.name} ({operation}, JDK {java}, {profiles}) "
                   f"failed with exit code {result.returncode}.")
        summary = os.environ.get("GITHUB_STEP_SUMMARY")
        if summary:
            try:
                write_maven_failure_summary(summary, log, failure)
            except OSError:
                print("Could not write the GitHub job summary.", file=sys.stderr)
        raise ValueError(f"{failure} Log: {log}")


def prepare(args):
    version = ET.parse("pom.xml").findtext("{*}version")
    require(args.tag == "v" + str(version) and SAFE.fullmatch(version) and
            not version.endswith("-SNAPSHOT"), f"Tag must match the release POM version {version}")
    head = git("rev-parse", "HEAD")
    require(head == git("rev-parse", "--verify", "refs/tags/" + args.tag + "^{commit}"),
            "The checkout does not match the release tag")
    require(not git("status", "--porcelain", "--untracked-files=normal"),
            "Run prepare in a clean checkout of the release tag")
    args.bundle.mkdir(parents=True, exist_ok=True)
    resume = args.bundle / "prepare-state.json"
    plan = {"tag": args.tag, "commit": head, "version": version, "profiles": [
        [java, profile, list(modules)] for java, profile, modules in STAGES]}
    if resume.exists():
        state = json.loads(resume.read_text())
        prev = state["plan"]
        done = state["completed"]
        require(all(prev[k] == plan[k] for k in ("tag", "commit", "version"))
                and prev["profiles"][:done] == plan["profiles"][:done],
                "Use a new bundle for a different release or completed reactor")
        state["plan"] = plan
    else:
        require(not any(args.bundle.iterdir()), f"Prepare needs a new bundle directory: {args.bundle}")
        state = {"plan": plan, "completed": 0, "files": {}}
        resume.write_text(json.dumps(state) + "\n")
    files = state["files"]
    repo = args.bundle / "repository"
    for rel, expected in files.items():
        with (repo / rel).open("rb") as f:
            require(digest(f) == expected, f"Previously staged file changed: {rel}")
    for i, (java, profiles, modules) in enumerate(STAGES, 1):
        if i <= state["completed"]:
            continue
        stage = args.bundle / "logs" / str(i)
        stage.mkdir(parents=True, exist_ok=True)
        with tempfile.TemporaryDirectory(prefix="stage-", dir=args.bundle) as temp:
            local = Path(temp)
            natives = jni_resources(args.bundle / "logs/native") if i == 1 else nullcontext()
            with natives:
                run_stage(java, profiles, modules, args.settings, stage, local)
            poms = sorted(local.rglob("*.pom"))
            require(poms and set(modules) <= {p.parent.parent.name for p in poms},
                    f"Missing requested modules in {profiles}")
            for pom in poms:
                require(pom.parent.name == version, f"Unexpected version: {pom}")
                if "scala-2.13" in profiles.split(",") and pom.parent.parent.name in SPARK4_SHARED:
                    continue
                for source in sorted(pom.parent.iterdir()):
                    if source.suffix in (".sha1", ".md5", ".sha256", ".sha512"):
                        continue
                    rel = str(source.relative_to(local))
                    if rel in files:
                        continue
                    target = repo / rel
                    target.parent.mkdir(parents=True, exist_ok=True)
                    source.replace(target)
                    with target.open("rb") as f:
                        files[rel] = digest(f)
        state["completed"] = i
        tmp = resume.with_suffix(".tmp")
        tmp.write_text(json.dumps(state, indent=2) + "\n")
        tmp.replace(resume)
    natives = {}
    for artifact, lib in JNI.items():
        with (args.bundle / "logs/native" / lib).open("rb") as stream:
            natives[artifact] = digest(stream)
    with (args.bundle / "logs/native/tantivy-Cargo.lock").open("rb") as stream:
        cargo_lock = digest(stream)
    manifest = {"tag": args.tag, "commit": head, "version": version, "native": natives,
                "vectorCommit": vector_revision(), "rustImage": RUST_IMAGE, "tantivyCargoLock": cargo_lock,
                "artifacts": release_artifacts(), "files": files}
    (args.bundle / "manifest.json").write_text(json.dumps(manifest, indent=2) + "\n")
    verify(args.bundle)


def verify(bundle):
    manifest = json.loads((bundle / "manifest.json").read_text())
    version, files = manifest["version"], manifest["files"]
    require(SAFE.fullmatch(version) and not version.endswith("-SNAPSHOT") and
            manifest["tag"] == "v" + version and re.fullmatch(r"[0-9a-f]{40}", manifest["commit"]),
            "Invalid release provenance")
    repository = bundle / "repository"
    artifacts = {}
    for rel, checksum in files.items():
        path = Path(rel)
        require(len(path.parts) == 6 and path.parts[:3] == ("org", "apache", "paimon") and
                path.parts[-2] == version and all(SAFE.fullmatch(p) for p in path.parts),
                f"Invalid Maven path {rel}")
        artifact = path.parts[3]
        prefix = artifact + "-" + version
        require(re.fullmatch(re.escape(prefix) + r"(?:-[\w.-]+)?\.(?:jar|pom)", path.name),
                f"Invalid release filename {rel}")
        p = repository / path
        require(repository.resolve() in p.resolve().parents, f"Outside bundle: {rel}")
        with p.open("rb") as stream:
            require(digest(stream) == checksum, f"SHA-256 mismatch: {rel}")
        artifacts.setdefault(artifact, {})[path.name] = rel
    expected = set(manifest["artifacts"])
    require(artifacts.keys() == expected,
            f"Maven reactor inventory differs: missing {sorted(expected - artifacts.keys())}, "
            f"unexpected {sorted(artifacts.keys() - expected)}")
    require(REQUIRED <= artifacts.keys(), "Missing product artifacts: " +
            ", ".join(sorted(REQUIRED - artifacts.keys())))
    poms = {}
    for artifact, entries in artifacts.items():
        prefix = artifact + "-" + version
        require(prefix + ".pom" in entries, f"Missing POM: {artifact}")
        poms[artifact] = ET.parse(repository / entries[prefix + ".pom"]).getroot()
    require("paimon-parent" in poms, "Missing paimon-parent POM")
    defaults = {el.tag.split("}")[-1]: el.text for el in poms["paimon-parent"].findall("{*}properties/*")}
    for artifact, lib in JNI.items():
        require(artifact in artifacts, f"Missing JNI package: {artifact}")
        name = f"{artifact}-{version}.jar"
        with zipfile.ZipFile(repository / artifacts[artifact][name]) as jar:
            with jar.open("native/linux-amd64/" + lib) as stream:
                require(digest(stream) == manifest["native"][artifact], f"Wrong JNI library in {artifact}")
            with jar.open("native/linux-amd64/" + lib) as stream:
                elf = stream.read(20)
                require(elf[:6] == b"\x7fELF\x02\x01" and elf[18:20] == b"\x3e\x00",
                        f"Invalid Linux x86_64 library: {lib}")
    for artifact, (classfile, major) in {
        "paimon-format": ("format/avro/AvroFileFormat", 52),
        "paimon-hive-catalog": ("hive/HiveCatalog", 52),
        "paimon-flink-1.20": ("flink/AbstractFlinkTableFactory", 52),
        "paimon-flink-2.2": ("flink/AbstractFlinkTableFactory", 55),
        "paimon-spark-3.5_2.13": ("spark/SparkCatalog", 52),
        "paimon-spark-4.2_2.13": ("spark/SparkCatalog", 61),
        "paimon-spark-common_2.13": ("spark/AbstractSparkInternalRow", 61),
        "paimon-spark-ut_2.13": ("spark/BinPackingSplitsTest", 61),
    }.items():
        classifier = "-tests" if artifact == "paimon-spark-ut_2.13" else ""
        jar_path = repository / artifacts[artifact][f"{artifact}-{version}{classifier}.jar"]
        with zipfile.ZipFile(jar_path) as jar:
            with jar.open("org/apache/paimon/" + classfile + ".class") as stream:
                header = stream.read(8)
            require(header[:4] == b"\xca\xfe\xba\xbe" and int.from_bytes(header[6:8], "big") == major,
                    f"Unexpected bytecode for {classfile} in {artifact}")
    helper_deps = poms["paimon-spark-ut_2.13"].findall("{*}dependencies/{*}dependency/{*}artifactId")
    require(any(dep.text == "paimon-spark4-common_2.13" for dep in helper_deps),
            "The shared Spark test helper must resolve the Spark 4 / Scala 2.13 package")
    for artifact, pom in poms.items():
        props = {**defaults, **{el.tag.split("}")[-1]: el.text for el in pom.findall("{*}properties/*")},
                 "project.version": version, "project.groupId": GROUP}
        def expand(text):
            for _ in range(5):
                value = re.sub(r"\$\{([^}]+)\}", lambda m: props.get(m[1], m[0]), text)
                if value == text:
                    return value
                text = value
            raise ValueError(f"Recursive POM property in {artifact}: {text}")
        group = pom.findtext("{*}groupId") or pom.findtext("{*}parent/{*}groupId")
        ver = pom.findtext("{*}version") or pom.findtext("{*}parent/{*}version")
        require((group, expand(pom.findtext("{*}artifactId", "")), ver) == (GROUP, artifact, version),
                f"Incorrect Maven coordinates in {artifact} POM")
        if pom.findtext("{*}parent/{*}groupId") == GROUP:
            parent = pom.find("{*}parent")
            require(parent.findtext("{*}artifactId") in poms and parent.findtext("{*}version") == version,
                    f"Missing or incorrect Paimon parent for {artifact}")
        if pom.findtext("{*}packaging", "jar") != "pom":
            require(artifact + "-" + version + ".jar" in artifacts[artifact], f"Missing main JAR: {artifact}")
        for dep in pom.findall("{*}dependencies/{*}dependency"):
            if (expand(dep.findtext("{*}groupId", "")) != GROUP
                    or dep.findtext("{*}scope", "compile") not in ("compile", "runtime")):
                continue
            name = expand(dep.findtext("{*}artifactId"))
            ver = expand(dep.findtext("{*}version", version))
            if ver == version or name in artifacts:
                ext = dep.findtext("{*}type", "jar")
                classifier = dep.findtext("{*}classifier", "tests" if ext == "test-jar" else "")
                filename = name + "-" + ver + ("-" + classifier if classifier else "") + "." + ("jar" if ext == "test-jar" else ext)
                require(ver == version and filename in artifacts.get(name, {}),
                        f"{artifact} depends on an unstaged artifact: {filename}")
    print(f"Verified {len(artifacts)} Maven coordinates, {len(files)} files for "
          f"{manifest['tag']} at {manifest['commit']}", flush=True)
    return manifest, artifacts


def authorization(settings, server_id):
    root = ET.parse(settings).getroot()
    server = next((s for s in root.findall("{*}servers/{*}server")
                   if s.findtext("{*}id") == server_id), None)
    require(server is not None, f"No server with id {server_id} in {settings}")
    def field(name):
        value = server.findtext("{*}" + name, "")
        value = re.sub(r"\$\{env\.([^}]+)\}", lambda m: os.environ.get(m[1], ""), value)
        require(value and not value.startswith(("{", "${")), f"Unresolved {name} for {server_id}")
        return value
    return "Basic " + base64.b64encode((field("username") + ":" + field("password")).encode()).decode()


def remote_digest(rel, auth):
    req = Request(REPOSITORY + rel)
    req.add_unredirected_header("Authorization", auth)
    try:
        with urlopen(req, timeout=120) as response:
            return digest(response)
    except HTTPError as e:
        if e.code == 404:
            return None
        raise ValueError(f"GitHub returned HTTP {e.code} for {rel}") from e


def publish(args):
    manifest, artifacts = verify(args.bundle)
    repo = args.bundle / "repository"
    auth = authorization(args.settings, args.server_id)
    files = manifest["files"]
    missing = set()
    for rel, expected in files.items():
        actual = remote_digest(rel, auth)
        if actual is None:
            missing.add(rel)
        else:
            require(actual == expected, "Published bytes differ, refusing upload: " + rel)
    print(f"{len(missing)} of {len(files)} files are missing", flush=True)
    if args.check or not missing:
        return
    with tempfile.TemporaryDirectory(prefix="paimon-maven-upload-") as temp:
        for artifact, entries in artifacts.items():
            version = manifest["version"]
            prefix = artifact + "-" + version
            pom = repo / entries[prefix + ".pom"]
            pending = {name: rel for name, rel in entries.items() if rel in missing}
            if not pending:
                continue
            base = maven(args.settings) + [DEPLOY, "-DgroupId=" + GROUP, "-DartifactId=" + artifact,
                    "-Dversion=" + version, "-DpomFile=" + str(pom), "-DgeneratePom=false",
                    "-DrepositoryId=" + args.server_id, "-Durl=" + REPOSITORY]
            if len(pending) == len(entries):
                # Deploy each new GAV with the POM and classifiers attached by this reactor.
                main = repo / entries.get(prefix + ".jar", entries[prefix + ".pom"])
                cmd = base + ["-Dfile=" + str(main), "-Dpackaging=" + main.suffix[1:]]
                jars = [name for name in entries if name.startswith(prefix + "-")]
                if jars:
                    cmd += ["-Dfiles=" + ",".join(str(repo / entries[name]) for name in jars),
                            "-Dtypes=" + ",".join("jar" for name in jars),
                            "-Dclassifiers=" + ",".join(name[len(prefix) + 1:-4] for name in jars)]
                subprocess.run(cmd, cwd=temp, check=True)
            else:
                for name, rel in pending.items():
                    classifier, ext = name[len(prefix):].rsplit(".", 1)
                    # deploy-file auto-attaches a POM for jar packaging. In repair mode,
                    # explicitly override the extension so only the missing file is sent.
                    cmd = base + ["-Dfile=" + str(repo / rel), "-Dpackaging=pom", "-Dextension=" + ext]
                    if classifier:
                        cmd.append("-Dclassifier=" + classifier[1:])
                    subprocess.run(cmd, cwd=temp, check=True)
            for rel in pending.values():
                require(remote_digest(rel, auth) == files[rel], f"Upload verification failed: {rel}")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    sub = parser.add_subparsers(dest="action", required=True)
    for name in ("prepare", "verify", "publish"):
        cmd = sub.add_parser(name)
        cmd.add_argument("--bundle", required=True, type=Path)
        if name != "verify":
            cmd.add_argument("--settings", type=Path, default=Path.home() / ".m2/settings.xml")
        if name == "prepare":
            cmd.add_argument("--tag", required=True)
        if name == "publish":
            cmd.add_argument("--server-id", default="github")
            cmd.add_argument("--check", action="store_true", help="Only compare with GitHub Packages")
    args = parser.parse_args()
    args.bundle = args.bundle.resolve()
    if args.action == "verify":
        verify(args.bundle)
    else:
        args.settings = args.settings.resolve()
        (prepare if args.action == "prepare" else publish)(args)


if __name__ == "__main__":
    try:
        main()
    except (OSError, ValueError, KeyError, subprocess.CalledProcessError) as error:
        sys.exit(str(error))
