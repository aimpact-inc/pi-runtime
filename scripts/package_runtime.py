#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Build one local archive or assemble and check a four-platform distribution."""
import argparse
import hashlib
import json
from pathlib import Path
import struct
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
        valid = len(data) >= 32 and data[:4] == b"\xcf\xfa\xed\xfe" and int.from_bytes(data[4:8], "little") == cpu
    elif "windows" in target:
        valid = len(data) >= 64 and data[:2] == b"MZ"
        if valid:
            pe = int.from_bytes(data[60:64], "little")
            valid = pe + 6 <= len(data) and data[pe:pe+6] == b"PE\0\0\x64\x86"
    else:
        valid = len(data) >= 64 and data[:6] == b"\x7fELF\x02\x01" and data[18:20] == b"\x3e\0"
    require(valid, f"Wrong executable type for {target}")


def code_sha256(data, target):
    # Compute a canonical digest over executable image bytes excluding platform
    # code signatures and alignment padding added during signing.
    check_machine(data, target)
    file_len = len(data)
    if target in ("aarch64-apple-darwin", "x86_64-apple-darwin"):
        page_size = 0x4000 if target == "aarch64-apple-darwin" else 0x1000
        _, _, _, _, ncmds, sizeofcmds, _, _ = struct.unpack("<IIIIIIII", data[:32])
        require(ncmds >= 1 and 8 <= sizeofcmds <= 65536 and 32 + sizeofcmds <= file_len,
                "Invalid Mach-O load commands range")
        prefix = bytearray(data[:32 + sizeofcmds])
        off = 32
        linkedit = None
        code_sig = None
        for idx in range(ncmds):
            require(off + 8 <= 32 + sizeofcmds, "Truncated Mach-O load command")
            cmd, cmdsize = struct.unpack("<II", prefix[off:off+8])
            require(cmdsize >= 8 and cmdsize % 8 == 0 and off + cmdsize <= 32 + sizeofcmds,
                    "Invalid Mach-O load command size")
            if cmd == 0x19:
                require(cmdsize >= 72, "Short LC_SEGMENT_64 command")
                segname = bytes(prefix[off+8:off+24]).split(b"\x00", 1)[0]
                _, _, fileoff, filesize = struct.unpack("<QQQQ", prefix[off+24:off+56])
                if segname == b"__LINKEDIT":
                    require(linkedit is None, "Duplicate __LINKEDIT segment")
                    linkedit = (off, fileoff, filesize)
                elif filesize > 0:
                    require(fileoff + filesize <= file_len, "Mach-O segment out of bounds")
            elif cmd == 0x1D:
                require(cmdsize == 16 and idx + 1 == ncmds and code_sig is None,
                        "Invalid LC_CODE_SIGNATURE position or size")
                dataoff, datasize = struct.unpack("<II", prefix[off+8:off+16])
                code_sig = (off, dataoff, datasize)
            off += cmdsize
        require(off == 32 + sizeofcmds and linkedit is not None,
                "Missing __LINKEDIT or Mach-O load command mismatch")
        le_off, le_fileoff, le_filesize = linkedit
        require(le_fileoff >= 32 + sizeofcmds and le_fileoff + le_filesize == file_len,
                "Mach-O __LINKEDIT does not end at EOF")
        if code_sig is not None:
            cs_off, dataoff, datasize = code_sig
            require(dataoff >= le_fileoff and dataoff % 16 == 0 and dataoff + datasize == file_len,
                    "Invalid LC_CODE_SIGNATURE bounds")
            read_end = dataoff
            pad = 0
            struct.pack_into("<II", prefix, 16, ncmds - 1, sizeofcmds - 16)
            prefix[cs_off:cs_off+16] = b"\x00" * 16
        else:
            read_end = file_len
            pad = (16 - (file_len % 16)) % 16
        canon_end = read_end + pad
        canon_le_fs = canon_end - le_fileoff
        canon_le_vms = ((canon_le_fs + page_size - 1) // page_size) * page_size
        struct.pack_into("<Q", prefix, le_off + 32, canon_le_vms)
        struct.pack_into("<Q", prefix, le_off + 48, canon_le_fs)
        hasher = hashlib.sha256()
        hasher.update(prefix)
        hasher.update(memoryview(data)[len(prefix):read_end])
        if pad:
            hasher.update(b"\x00" * pad)
        return hasher.hexdigest()

    if target == "x86_64-pc-windows-msvc":
        pe_off = struct.unpack("<I", data[0x3C:0x40])[0]
        require(64 <= pe_off <= 65536 and pe_off + 24 <= file_len, "Invalid PE header offset")
        sig, mach, nsec, _, sym_ptr, nsym, opt_sz, _ = struct.unpack("<4sHHIIIHH", data[pe_off:pe_off+24])
        require(sig == b"PE\x00\x00" and mach == 0x8664 and 1 <= nsec <= 96
                and sym_ptr == 0 and nsym == 0 and 152 <= opt_sz <= 4096,
                "Invalid PE COFF header")
        opt = pe_off + 24
        sec_tab = opt + opt_sz
        hdr_len = sec_tab + nsec * 40
        require(hdr_len <= 65536 and hdr_len <= file_len, "Invalid PE header length")
        prefix = bytearray(data[:hdr_len])
        require(struct.unpack("<H", prefix[opt:opt+2])[0] == 0x020B, "Expected PE32+ optional header")
        size_of_headers = struct.unpack("<I", prefix[opt+60:opt+64])[0]
        num_rva = struct.unpack("<I", prefix[opt+108:opt+112])[0]
        require(size_of_headers >= hdr_len and size_of_headers <= file_len and num_rva >= 5,
                "Invalid PE optional header")
        cert_off, cert_sz = struct.unpack("<II", prefix[opt+144:opt+152])
        max_raw_end = size_of_headers
        for sec in range(nsec):
            so = sec_tab + sec * 40
            raw_sz, raw_ptr = struct.unpack("<II", prefix[so+16:so+24])
            if raw_sz > 0:
                require(raw_ptr >= size_of_headers and raw_ptr + raw_sz <= file_len,
                        "PE section out of bounds")
                max_raw_end = max(max_raw_end, raw_ptr + raw_sz)
        if cert_off == 0 and cert_sz == 0:
            require(file_len == max_raw_end, "Unexpected PE trailing overlay")
            read_end = file_len
            pad = (8 - (file_len % 8)) % 8
        else:
            aligned_end = ((max_raw_end + 7) // 8) * 8
            require(cert_off == aligned_end and cert_sz > 0 and cert_off + cert_sz == file_len,
                    "Invalid PE certificate table bounds")
            read_end = cert_off
            pad = 0
        prefix[opt+64:opt+68] = b"\x00" * 4
        prefix[opt+144:opt+152] = b"\x00" * 8
        hasher = hashlib.sha256()
        hasher.update(prefix)
        hasher.update(memoryview(data)[hdr_len:read_end])
        if pad:
            hasher.update(b"\x00" * pad)
        return hasher.hexdigest()

    if target == "x86_64-unknown-linux-gnu":
        return sha(data)

    raise ValueError(f"Unsupported target: {target}")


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
        if label in {"jsonschema-graph-0.67.0", "jsonschema-regex-0.67.0", "jsonschema-value-0.67.0"}:
            files = [ROOT / "LICENSES" / "jsonschema-0.67.0.txt"]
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
                                     "codeSha256": code_sha256(data, target),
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
            exe_data = z.read(exe)
            expected_code_sha = code_sha256(exe_data, target)
            require(manifest.get("codeSha256") == expected_code_sha,
                    f"Code checksum mismatch in {name}")
        archives[name] = {"target": target, "sha256": sha(path.read_bytes()),
                          "executableSha256": manifest["sha256"][exe],
                          "codeSha256": expected_code_sha,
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
