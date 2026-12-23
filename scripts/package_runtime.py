#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Build one local archive or assemble and check a four-platform distribution."""
import argparse
import hashlib
import json
from pathlib import Path
import subprocess
import tempfile
import zipfile

ROOT = Path(__file__).resolve().parents[1]
TARGETS = ("aarch64-apple-darwin", "x86_64-apple-darwin",
           "x86_64-pc-windows-msvc", "x86_64-unknown-linux-gnu")
NOTICES = "THIRD-PARTY-NOTICES.txt"
PROJECT = ("LICENSE", "NOTICE", "LICENSES/MIT.txt", "LICENSES/NOTICE-upstream.txt")


def require(condition, message):
    if not condition:
        raise ValueError(message)


def run(*args):
    return subprocess.check_output(args, cwd=ROOT)


def clean_commit():
    require((ROOT / ".git").exists(), "Packaging requires a Git checkout")
    require(not run("git", "--no-optional-locks", "status", "--porcelain=v1", "-z",
                    "--untracked-files=normal"), "Commit or remove local changes before packaging")
    return run("git", "rev-parse", "--verify", "HEAD^{commit}").decode().strip()


def sha(data):
    return hashlib.sha256(data).hexdigest()


def encode(obj):
    return (json.dumps(obj, sort_keys=True, indent=2) + "\n").encode()


def binary_name(target):
    return "pi-runtime.exe" if "windows" in target else "pi-runtime"


def archive_name(version, target):
    return f"pi-runtime-{version}-{target}.zip"


def check_machine(data, target):
    # Check the executable itself before trusting a filename or target label.
    if target.endswith("-apple-darwin"):
        cpu = 0x0100000C if target.startswith("aarch64") else 0x01000007
        valid = data[:4] == b"\xcf\xfa\xed\xfe" and int.from_bytes(data[4:8], "little") == cpu
    elif "windows" in target:
        pe = int.from_bytes(data[60:64], "little")
        valid = data[:2] == b"MZ" and data[pe:pe+6] == b"PE\0\0\x64\x86"
    else:
        valid = data[:6] == b"\x7fELF\x02\x01" and data[18:20] == b"\x3e\0"
    require(valid, f"Wrong executable type for {target}")


def handshake(exe):
    with tempfile.TemporaryDirectory() as tmp:
        config = Path(tmp).resolve() / "config.json"
        config.write_bytes(encode({"provider": "ollama", "model": "offline-check",
                                   "contextWindow": 4096, "maxTokens": 512,
                                   "sessionDir": str(config.parent), "sessionId": "package"}))
        result = subprocess.run([str(exe), "--mode", "rpc", "--host-config", str(config)],
                                input=b'{"id":"stop","type":"stop"}\n', capture_output=True,
                                timeout=30, check=True, cwd=tmp)
    frames = [json.loads(line) for line in result.stdout.splitlines()]
    require(frames and frames[0]["type"] == "ready" and frames[0]["protocol"] == "rpi"
            and any(f.get("id") == "stop" and f.get("success") for f in frames),
            "RPC startup or shutdown check failed")
    return frames[0]


def third_party(packages):
    # Use Cargo's actual compiler artifacts for this target, including build
    # dependencies. The lockfile alone would include unrelated platforms.
    text = ["pi-runtime third-party notices", "Package names, versions and license expressions from Cargo."]
    for pkg in sorted(packages, key=lambda p: (p["name"], p["version"])):
        label = f'{pkg["name"]}-{pkg["version"]}'
        root = Path(pkg["manifest_path"]).parent
        files = sorted(p for p in root.iterdir() if p.is_file() and
                       p.name.lower().startswith(("license", "licence", "copying", "notice", "copyright")))
        # These subcrates omit the workspace license from their crate archives.
        if label in {"jsonschema-graph-0.65.0", "jsonschema-regex-0.65.0", "jsonschema-value-0.65.0"}:
            files = [ROOT / "LICENSES" / "jsonschema-0.65.0.txt"]
        if label in {"uuid-simd-0.8.0", "vsimd-0.8.0"}:
            files = [ROOT / "LICENSES" / "simd-0.8.0.txt"]
        if pkg["license"] == "Apache-2.0 OR BSL-1.0":
            files = [p for p in files if "apache" in p.name.lower()]
        require(pkg["license"] and files, f"Missing third-party license for {label}")
        text.append(f'\n=== {label} ({pkg["license"]}) ===')
        for file in files:
            contents = file.read_text(encoding="utf-8")
            require(contents.strip(), f"Empty license for {label}")
            text.extend([file.name, contents])
    return "\n".join(text).encode()


def metadata(target=None):
    options = ["--filter-platform", target] if target else ["--no-deps"]
    data = json.loads(run("cargo", "metadata", "--locked", "--format-version=1", *options))
    pkgs = {p["id"]: p for p in data["packages"]}
    runtime = next(p for p in pkgs.values() if p["name"] == "pi-runtime" and not p["source"])
    return pkgs, runtime


def build(destination, target, commit):
    pkgs, runtime = metadata(target)
    output = run("cargo", "build", "--release", "--locked", "--target", target,
                 "-p", "pi-runtime", "--message-format=json-render-diagnostics")
    artifacts = [json.loads(line) for line in output.splitlines()]
    built = {a["package_id"] for a in artifacts if a["reason"] == "compiler-artifact"}
    deps = [pkgs[ident] for ident in sorted(built) if pkgs[ident]["source"]]
    require(deps, "No dependency inventory")
    executables = [a["executable"] for a in artifacts if a["reason"] == "compiler-artifact"
                   and a["package_id"] == runtime["id"] and a["executable"]]
    require(len(executables) == 1, "Expected one runtime executable")
    exe = Path(executables[0])
    data = exe.read_bytes()
    check_machine(data, target)
    ready = handshake(exe)
    expected = {"version": runtime["version"], "target": target, "commit": commit, "dirty": False}
    require(ready["build"] == expected and sha(exe.read_bytes()) == sha(data),
            "Built executable does not match the clean checkout or target")
    files = {name: (ROOT / name).read_bytes() for name in PROJECT}
    files[binary_name(target)] = data
    files[NOTICES] = third_party(deps)
    files["manifest.json"] = encode({"build": expected, "contractVersion": ready["contractVersion"],
                                     "dependencyCount": len(deps),
                                     "sha256": {k: sha(v) for k, v in files.items()}})
    require(clean_commit() == commit, "Source changed during packaging")
    destination.mkdir(parents=True, exist_ok=True)
    path = destination / archive_name(runtime["version"], target)
    with tempfile.TemporaryDirectory(dir=destination) as tmp:
        archive = Path(tmp) / path.name
        with zipfile.ZipFile(archive, "w") as out:
            for name, body in sorted(files.items()):
                entry = zipfile.ZipInfo(name)
                entry.create_system = 3
                entry.external_attr = (0o100755 if name == binary_name(target) else 0o100644) << 16
                out.writestr(entry, body, compress_type=zipfile.ZIP_DEFLATED, compresslevel=9)
        archive.replace(path)
    print(f"{target} {commit} contract={ready['contractVersion']} dependencies={len(deps)}")
    print(f"{sha(path.read_bytes())}  {path.name}")


def inventory(folder, commit):
    version = metadata()[1]["version"]
    archives = {}
    contract = None
    for target in TARGETS:
        name = archive_name(version, target)
        path = folder / name
        exe = binary_name(target)
        with zipfile.ZipFile(path) as z:
            expected = {*PROJECT, NOTICES, exe}
            require(sorted(z.namelist()) == sorted(expected | {"manifest.json"}), f"Invalid contents in {name}")
            manifest = json.loads(z.read("manifest.json"))
            require(manifest["build"] == {"version": version, "commit": commit,
                    "target": target, "dirty": False}, f"Unpinned build in {name}")
            if contract is None:
                contract = manifest["contractVersion"]
            require(type(contract) is int and contract > 0 and manifest["contractVersion"] == contract,
                    f"Inconsistent RPC contract in {name}")
            require(manifest["sha256"] == {k: sha(z.read(k)) for k in expected},
                    f"File checksum mismatch in {name}")
            require(all(z.read(k) == (ROOT / k).read_bytes() for k in PROJECT),
                    f"Incorrect project notices in {name}")
            require(manifest["dependencyCount"] > 0 and
                    z.read(NOTICES).count(b"\n=== ") == manifest["dependencyCount"],
                    f"Incomplete notices in {name}")
            check_machine(z.read(exe), target)
        archives[name] = {"target": target, "sha256": sha(path.read_bytes()),
                          "executableSha256": manifest["sha256"][exe],
                          "dependencyCount": manifest["dependencyCount"]}
    sums = "".join(f"{v['sha256']}  {k}\n" for k, v in sorted(archives.items()))
    return {"SHA256SUMS": sums.encode(), "manifest.json": encode({
        "version": version, "commit": commit, "contractVersion": contract, "archives": archives})}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("command", choices=("build", "assemble", "verify"))
    parser.add_argument("--target", choices=TARGETS)
    parser.add_argument("--out", type=Path, required=True)
    args = parser.parse_args()
    if bool(args.target) != (args.command == "build"):
        parser.error("only build requires --target")
    commit = clean_commit()
    folder = args.out.resolve()
    if args.command == "build":
        build(folder, args.target, commit)
        return
    for name, contents in inventory(folder, commit).items():
        path = folder / name
        if args.command == "assemble":
            path.write_bytes(contents)
        require(path.read_bytes() == contents, f"Stale or invalid {name}")
    print(f"Validated {len(TARGETS)} targets at {commit}")


if __name__ == "__main__":
    try:
        main()
    except (OSError, ValueError, KeyError, zipfile.BadZipFile, subprocess.SubprocessError,
            StopIteration) as error:
        raise SystemExit(f"Packaging failed: {error}")
