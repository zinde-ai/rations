#!/usr/bin/env python3
"""Writes THIRD-PARTY-NOTICES.txt: the license texts of all that is compiled into the images of
rations-server and of the playground, and into the library that the Go module links. Run it after a change of
Cargo.lock or of a COPYING.* file of the analyzers, and after a new Rust release:

    python3 -I scripts/license-notices.py      (or: make notices)

What is compiled in comes from `cargo tree` on Cargo.lock, for the targets below; the texts come from the
sources that cargo downloads. A crate that ships no license file is in ELSEWHERE, with the place of its text.
The Rust standard library is compiled in too. Its notices come from the toolchain that runs this script (its
rust-docs component): the pages COPYRIGHT-library.html and COPYRIGHT.html and the texts in licenses/, all in
share/doc/rust of the sysroot. Its crates are those that the toolchain has a lib*.rlib of, and libm.

The script fails when a crate has no text, rather than leave it out. It needs only cargo, rustc and python3.
crates/rations/tests/license_notices.rs has the same targets and checks the file.
"""

import html
import json
import os
import re
import subprocess
import sys
from html.parser import HTMLParser

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
OUTPUT = "THIRD-PARTY-NOTICES.txt"
ANALYZERS = "crates/rations/src/analyzer"

LINUX = ["x86_64-unknown-linux-gnu", "aarch64-unknown-linux-gnu"]
MACOS = ["x86_64-apple-darwin", "aarch64-apple-darwin"]
# What we give to others, and the targets it is built for.
SHIPPED = {
    "rations-server": LINUX,
    "rations-playground": LINUX,
    "rations-ffi": LINUX + MACOS,
}

KUBE = "scripts/licenses/kube"
LINDERA = "scripts/licenses/lindera"
OPENTELEMETRY = "scripts/licenses/opentelemetry"
JIEBA = ANALYZERS + "/COPYING.jieba"
# Crates without a license file. The texts in scripts/licenses are those of the crates' repositories.
ELSEWHERE = {
    "include-flate-codegen": JIEBA,
    "include-flate-compress": JIEBA,
    "jieba-macros": JIEBA,
    "jieba-rs": JIEBA,
    "kube": KUBE,
    "kube-client": KUBE,
    "kube-core": KUBE,
    "lindera": LINDERA,
    "lindera-dictionary": LINDERA,
    "lindera-segmenter": LINDERA,
    "opentelemetry": OPENTELEMETRY,
    "opentelemetry-http": OPENTELEMETRY,
    "opentelemetry-otlp": OPENTELEMETRY,
    "opentelemetry-proto": OPENTELEMETRY,
    "opentelemetry_sdk": OPENTELEMETRY,
    "tonic-prost": "scripts/licenses/tonic",
}
# License files (both the GPL) of what we do not ship or take: the word lists for the tests of the stemmers are
# not compiled in, and zstd is under the BSD license or the GPL, of which we take the BSD one.
NOT_USED = {("rust-stemmers", "test_data/LICENSE"), ("zstd-sys", "zstd/COPYING")}

LICENSE_FILE = re.compile(r"(un)?licen[cs]e|copying|copyright|notice|patents|authors", re.IGNORECASE)
CODE = (".rs", ".c", ".h", ".py", ".go", ".sh", ".toml", ".json")
LINE = "=" * 78

# The crates of the standard library that are Rust's own, so their license is that of the library itself.
RUST_OWN = re.compile(r"alloc|core|std|std-detect|sysroot|test|unwind|proc-macro|panic-.*|profiler-builtins|"
                      r"compiler-builtins|rustc-std-workspace-.*")
# Crates whose source is part of one of Rust's own, so they have no rlib.
INSIDE_RUST_OWN = {"libm"}  # in compiler_builtins
CRATE_HEADING = re.compile(r"[^<]*?([A-Za-z0-9_-]+?)-\d+\.\d+\.\d+[^<]*</h3>")
NEEDS_DOCS = "add the license files of the toolchain with `rustup component add rust-docs`"


def cargo(*args):
    done = subprocess.run(["cargo", *args], cwd=ROOT, stdout=subprocess.PIPE, check=True)
    return done.stdout.decode()


def compiled_in():
    """The (name, version) of every crate that is not ours."""
    found = set()
    for package, targets in SHIPPED.items():
        for target in targets:
            tree = cargo("tree", "--locked", "--all-features", "-e", "normal", "--prefix", "none",
                         "--no-dedupe", "-f", "{p}", "-p", package, "--target", target)
            for line in filter(None, tree.splitlines()):
                name, version = line.split()[:2]
                if ROOT not in line:
                    found.add((name, version.lstrip("v")))
    return found


def packages():
    """What cargo knows of each crate, by (name, version)."""
    found = {}
    for target in LINUX + MACOS:
        text = cargo("metadata", "--locked", "--all-features", "--format-version", "1",
                     "--filter-platform", target)
        for package in json.loads(text)["packages"]:
            found[package["name"], package["version"]] = package
    return found


def read(path):
    with open(path, encoding="utf-8", errors="replace") as file:
        text = file.read().replace("\r\n", "\n")
    return "\n".join(line.rstrip() for line in text.split("\n")).strip("\n")


def license_files(directory):
    """The license files of a crate, also of the code of others that it holds."""
    found = []
    for folder, _, names in os.walk(directory):
        for name in names:
            if LICENSE_FILE.match(name) and not name.lower().endswith(CODE):
                found.append(os.path.relpath(os.path.join(folder, name), directory))
    return sorted(found)


def rustc(*args):
    done = subprocess.run(["rustc", *args], cwd=ROOT, stdout=subprocess.PIPE, check=True)
    return done.stdout.decode().strip()


class PlainText(HTMLParser):
    """The text of a piece of a page, a paragraph per line, indented by the boxes that it is in."""

    def __init__(self):
        super().__init__()
        self.lines = []
        self.words = []
        self.depth = 0

    def end_line(self):
        text = " ".join("".join(self.words).split())
        if text:
            self.lines.append("    " * max(self.depth - 1, 0) + text)
        self.words = []

    def handle_starttag(self, tag, attrs):
        if tag in ("div", "h2", "p"):
            self.end_line()
        if tag == "div":
            self.depth += 1

    def handle_endtag(self, tag):
        if tag in ("div", "h2", "p"):
            self.end_line()
        if tag == "div":
            self.depth -= 1

    def handle_data(self, data):
        self.words.append(data)


def toolchain_file(docs, name):
    path = os.path.join(docs, name)
    if not os.path.isfile(path):
        sys.exit(f"license-notices: no {path}; {NEEDS_DOCS}")
    return read(path)


def crate_texts(page):
    """The crates of a page of the toolchain: by name with `-` for `_`, the name as the page has it and the license
    texts of all versions of the crate."""
    found = {}
    for section in page.split("<h3>")[1:]:
        heading = CRATE_HEADING.match(section)
        if heading:
            texts = found.setdefault(heading[1].replace("_", "-"), (heading[1], []))[1]
            texts += [html.unescape(t) for t in re.findall(r"<pre>(.*?)</pre>", section, re.DOTALL)]
    return found


def standard_library():
    """The version of the Rust toolchain, the outside crates in its standard library, and the (source, text) of
    every notice of the library."""
    sysroot = rustc("--print", "sysroot")
    details = dict(line.split(": ", 1) for line in rustc("-vV").splitlines() if ": " in line)
    docs = os.path.join(sysroot, "share", "doc", "rust")
    libraries = os.path.join(sysroot, "lib", "rustlib", details["host"], "lib")

    rlibs = (re.fullmatch(r"lib(\w+)-[0-9a-f]+\.rlib", n) for n in os.listdir(libraries))
    names = {m[1].replace("_", "-") for m in rlibs if m}
    if "std" not in names:
        sys.exit(f"license-notices: no standard library in {libraries}")
    names = sorted({n for n in names if not RUST_OWN.fullmatch(n)} | INSIDE_RUST_OWN)

    page = toolchain_file(docs, "COPYRIGHT-library.html")
    start = page.find('<h2 id="in-tree-files"')
    end = page.find('<h2 id="out-of-tree-dependencies"')
    if not 0 <= start < end:
        sys.exit(f"license-notices: no part about the in-tree files in COPYRIGHT-library.html of {docs}")
    overview = PlainText()
    overview.feed(page[start:end])
    overview.close()
    overview.end_line()
    notices = [("the in-tree part of COPYRIGHT-library.html", "\n".join(overview.lines))]

    named = re.findall(r"License:</b>([^<]*)<", page[start:end])
    licenses = {word for text in named for word in re.findall(r"[\w.+-]+", text)} - {"AND", "OR", "WITH"}
    if not licenses:
        sys.exit(f"license-notices: COPYRIGHT-library.html of {docs} names no license of the in-tree files")
    for license_name in sorted(licenses):
        path = f"licenses/{license_name}.txt"
        notices.append((path, toolchain_file(docs, path)))

    library = crate_texts(page)
    toolchain = None  # COPYRIGHT.html, read when the page of the library lacks a crate
    crates = []  # their names as the pages have them
    for name in names:
        crate = library.get(name)
        if crate is None:
            if toolchain is None:
                toolchain = crate_texts(toolchain_file(docs, "COPYRIGHT.html"))
            crate = toolchain.get(name)
        if not crate or not crate[1]:
            sys.exit(f"license-notices: no license text of {name}, which is in the standard library, in "
                     f"COPYRIGHT-library.html or COPYRIGHT.html of {docs}")
        spelled, texts = crate
        crates.append(spelled)
        notices += [(f"a text of {name}", "\n".join(line.rstrip() for line in t.split("\n")).strip("\n"))
                    for t in texts]
    return details["release"], crates, notices


def main():
    texts = []  # each text once
    numbers = {}  # the text without its spaces -> its number

    def number(path):
        return number_text(read(path), path)

    def number_text(text, source):
        key = "".join(text.split())
        if not key:
            sys.exit(f"license-notices: {source} is empty")
        if "GNUGENERALPUBLICLICENSE" in key[:200].upper():
            sys.exit(f"license-notices: {source} is the GPL; look at what it covers, then see NOT_USED")
        if key not in numbers:
            texts.append(text)
            numbers[key] = len(texts)
        return numbers[key]

    index = []
    copied = []
    for folder, _, names in os.walk(os.path.join(ROOT, ANALYZERS)):
        copied += [os.path.relpath(os.path.join(folder, n), ROOT) for n in names if n.startswith("COPYING.")]
    for path in sorted(copied):
        index.append(f"{path}: {number(os.path.join(ROOT, path))}")

    index.append("")
    known = packages()
    missing = []
    for name, version in sorted(compiled_in()):
        package = known[name, version]
        directory = os.path.dirname(package["manifest_path"])
        files = [f for f in license_files(directory) if (name, f) not in NOT_USED]
        paths = [os.path.join(directory, f) for f in files]
        if not any(os.sep not in f for f in files):
            if name not in ELSEWHERE:
                missing.append(f"{name} {version} ({package['license']}, {package['repository']})")
                continue
            paths.append(os.path.join(ROOT, ELSEWHERE[name]))
        listed = ", ".join(str(n) for n in sorted({number(p) for p in paths}))
        index.append(f"{name} {version} ({package['license'] or 'see the text'}): {listed}")
    if missing:
        sys.exit("license-notices: no license file; add the text to scripts/licenses and the crate to "
                 "ELSEWHERE in scripts/license-notices.py:\n  " + "\n  ".join(missing))

    version, names, notices = standard_library()
    listed = ", ".join(str(n) for n in sorted({number_text(text, source) for source, text in notices}))
    index.append(f"Rust standard library {version} (MIT OR Apache-2.0; with {', '.join(names)}): {listed}")

    parts = [
        "Rations contains the software below. Made by scripts/license-notices.py; do not edit.\n\n"
        "First the files copied into Rations, then the Rust crates (name, version, license), then the Rust\n"
        "standard library (version, license, the crates in it), each with the numbers of its notices. The\n"
        "notices follow, by number. A crate that names several licenses to choose from has the texts it ships.\n\n" + "\n".join(index)
    ]
    parts += [f"{LINE}\nNotice {n}\n{LINE}\n\n{text}" for n, text in enumerate(texts, 1)]
    with open(os.path.join(ROOT, OUTPUT), "w", encoding="utf-8", newline="\n") as file:
        file.write("\n\n".join(parts) + "\n")
    print(f"{OUTPUT}: {len(index) - 1} entries, {len(texts)} notices")


main()
