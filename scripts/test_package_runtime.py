#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
import hashlib
from pathlib import Path
import struct
import subprocess
import sys
import tempfile
import unittest

sys.path.insert(0, str(Path(__file__).resolve().parent))
import package_runtime  # noqa: E402


def make_macho(cputype: int, page_size: int, payload: bytes, sig: bytes | None) -> bytes:
    text_len = 64
    has_sig = sig is not None
    ncmds = 3 if has_sig else 2
    sizeofcmds = 72 + 72 + (16 if has_sig else 0)
    hdr_total = 32 + sizeofcmds
    # Real Mach-O files reserve zero-filled header padding before the first section.
    text_fileoff = 0x400
    assert hdr_total <= text_fileoff
    le_fileoff = text_fileoff + text_len
    if has_sig:
        unpadded_end = le_fileoff + len(payload)
        pad = (16 - (unpadded_end % 16)) % 16
        dataoff = unpadded_end + pad
        le_body = payload + (b"\x00" * pad) + sig
        le_filesize = len(le_body)
    else:
        le_body = payload
        le_filesize = len(le_body)
    le_vmsize = ((le_filesize + page_size - 1) // page_size) * page_size

    out = bytearray()
    out += struct.pack("<IIIIIIII", 0xFEEDFACF, cputype, 0, 2, ncmds, sizeofcmds, 0, 0)
    out += struct.pack("<II16sQQQQIIII", 0x19, 72, b"__TEXT", 0, text_len, text_fileoff, text_len, 5, 5, 0, 0)
    out += struct.pack("<II16sQQQQIIII", 0x19, 72, b"__LINKEDIT", 0x10000, le_vmsize, le_fileoff, le_filesize, 1, 1, 0, 0)
    if has_sig:
        out += struct.pack("<IIII", 0x1D, 16, dataoff, len(sig))
    out += b"\x00" * (text_fileoff - hdr_total)
    out += b"\x90" * text_len
    out += le_body
    return bytes(out)


def make_pe32_plus(section_data: bytes, cert: bytes | None) -> bytes:
    pe_off = 0x80
    opt_sz = 0xF0
    nsec = 1
    hdr_len = pe_off + 24 + opt_sz + nsec * 40
    size_of_headers = 0x400
    raw_ptr = size_of_headers
    max_raw_end = raw_ptr + len(section_data)
    out = bytearray(size_of_headers)
    out[0:2] = b"MZ"
    struct.pack_into("<I", out, 0x3C, pe_off)
    struct.pack_into("<4sHHIIIHH", out, pe_off, b"PE\x00\x00", 0x8664, nsec, 0, 0, 0, opt_sz, 0x22)
    opt = pe_off + 24
    struct.pack_into("<H", out, opt, 0x020B)
    struct.pack_into("<I", out, opt + 60, size_of_headers)
    struct.pack_into("<I", out, opt + 108, 16)
    sec_tab = opt + opt_sz
    struct.pack_into("<8sIIIIIIHHI", out, sec_tab, b".text", len(section_data), 0x1000, len(section_data), raw_ptr, 0, 0, 0, 0, 0x60000020)
    out += section_data
    if cert is not None:
        pad = (8 - (max_raw_end % 8)) % 8
        cert_off = max_raw_end + pad
        struct.pack_into("<I", out, opt + 64, 0x12345678)
        struct.pack_into("<II", out, opt + 144, cert_off, len(cert))
        out += b"\x00" * pad
        out += cert
    return bytes(out)


def make_elf64(body: bytes) -> bytes:
    hdr = bytearray(64)
    hdr[:6] = b"\x7fELF\x02\x01"
    hdr[18:20] = b"\x3e\x00"
    return bytes(hdr) + body


class CodeSha256Tests(unittest.TestCase):
    def test_synthetic_macho_invariance_and_tamper(self):
        for target, cputype, page_size in (
            ("aarch64-apple-darwin", 0x0100000C, 0x4000),
            ("x86_64-apple-darwin", 0x01000007, 0x1000),
        ):
            unsigned = make_macho(cputype, page_size, b"linkedit!", None)
            signed_a = make_macho(cputype, page_size, b"linkedit!", b"sig-a" * 10)
            signed_b = make_macho(cputype, page_size, b"linkedit!", b"sig-b" * 200)
            digest = package_runtime.code_sha256(unsigned, target)
            self.assertEqual(digest, package_runtime.code_sha256(signed_a, target))
            self.assertEqual(digest, package_runtime.code_sha256(signed_b, target))

            tampered = bytearray(signed_a)
            tampered[32 + 72 + 72 + 16 + 10] ^= 0x01
            self.assertNotEqual(digest, package_runtime.code_sha256(bytes(tampered), target))

            with self.assertRaises(ValueError):
                package_runtime.code_sha256(signed_a + b"\x00", target)

    def test_synthetic_pe32_plus_invariance_and_tamper(self):
        target = "x86_64-pc-windows-msvc"
        unsigned = make_pe32_plus(b"\xc3" * 35, None)
        signed = make_pe32_plus(b"\xc3" * 35, b"\x08\x00\x00\x00\x00\x02\x02\x00")
        digest = package_runtime.code_sha256(unsigned, target)
        self.assertEqual(digest, package_runtime.code_sha256(signed, target))

        tampered = bytearray(signed)
        tampered[0x400 + 5] ^= 0xFF
        self.assertNotEqual(digest, package_runtime.code_sha256(bytes(tampered), target))

        with self.assertRaises(ValueError):
            package_runtime.code_sha256(signed + b"\x00", target)

        with self.assertRaises(ValueError):
            package_runtime.code_sha256(unsigned + b"\x00", target)

    def test_elf64_full_file_digest(self):
        elf = make_elf64(b"elf-body")
        self.assertEqual(
            package_runtime.code_sha256(elf, "x86_64-unknown-linux-gnu"),
            hashlib.sha256(elf).hexdigest(),
        )

    @unittest.skipUnless(sys.platform == "darwin", "requires clang and codesign on macOS")
    def test_real_macos_codesign_invariance_and_tamper(self):
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            src = root / "hello.c"
            src.write_text("int main(void) { return 0; }\n", encoding="utf-8")
            ent = root / "ent.plist"
            ent.write_text(
                '<?xml version="1.0" encoding="UTF-8"?>'
                '<!DOCTYPE plist PUBLIC "-//Apple//DTD PLIST 1.0//EN" '
                '"http://www.apple.com/DTDs/PropertyList-1.0.dtd">'
                '<plist version="1.0"><dict>'
                '<key>com.apple.security.cs.allow-unsigned-executable-memory</key><true/>'
                '</dict></plist>',
                encoding="utf-8",
            )
            for arch, target in (("arm64", "aarch64-apple-darwin"), ("x86_64", "x86_64-apple-darwin")):
                orig = root / f"bin-{arch}"
                subprocess.run(["clang", "-arch", arch, str(src), "-o", str(orig)], check=True)
                orig_bytes = orig.read_bytes()
                expected = package_runtime.code_sha256(orig_bytes, target)

                signed = root / f"bin-{arch}-signed"
                signed.write_bytes(orig_bytes)
                subprocess.run(
                    [
                        "/usr/bin/codesign",
                        "--force",
                        "--options",
                        "runtime",
                        "--entitlements",
                        str(ent),
                        "--identifier",
                        "com.aimpact.test",
                        "--sign",
                        "-",
                        str(signed),
                    ],
                    check=True,
                )
                signed_bytes = signed.read_bytes()
                self.assertNotEqual(orig_bytes, signed_bytes)
                self.assertEqual(expected, package_runtime.code_sha256(signed_bytes, target))

                tampered = bytearray(signed_bytes)
                tampered[0x1000] ^= 0x01
                tampered_path = root / f"bin-{arch}-tampered"
                tampered_path.write_bytes(tampered)
                subprocess.run(
                    ["/usr/bin/codesign", "--force", "--sign", "-", str(tampered_path)],
                    check=True,
                )
                self.assertNotEqual(
                    expected,
                    package_runtime.code_sha256(tampered_path.read_bytes(), target),
                )


if __name__ == "__main__":
    unittest.main()
