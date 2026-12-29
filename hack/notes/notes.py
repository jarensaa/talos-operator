#!/usr/bin/env python3
"""Outlines of upstream release notes, for the release records (docs/scope.md §15.2, §15.6).

An outline is what internal/releases holds a record against: the sections of a release's notes,
each with a hash of its text, and the hash of the text that was reviewed. This writes the first
and leaves the second as it is, so a section that is new or says something else is unreviewed.

  notes.py talos v1.15.0             update the outline of Talos 1.15 from that tag's notes
  notes.py kubernetes 1.38           ... of Kubernetes 1.38, from its "Urgent Upgrade Notes"
  notes.py check                     do it for the newest release of every outline and of the
                                     minors after them, and say in Markdown what is to review
  --text                             print what upstream says in every section to review
  --reviewed                         record that the text as it is now was reviewed

It only reads what is public, over HTTPS.
"""

import argparse
import concurrent.futures
import hashlib
import json
import pathlib
import re
import sys
import tomllib
import urllib.error
import urllib.request

OUTLINES = pathlib.Path(__file__).resolve().parents[2] / "internal" / "releases" / "outlines"
RAW = "https://raw.githubusercontent.com"
AGENT = "talos-operator (+https://github.com/jarensaa/talos-operator)"


def get(url):
    """The document at url, or None if there is none."""
    request = urllib.request.Request(url, headers={"User-Agent": AGENT})
    try:
        with urllib.request.urlopen(request, timeout=60) as answer:  # noqa: S310
            return answer.read().decode()
    except urllib.error.HTTPError as err:
        if err.code == 404:
            return None
        raise


def digest(text):
    # Only the words count: a rewrapped paragraph says the same.
    return hashlib.sha256(" ".join(text.split()).encode()).hexdigest()


def talos(tag):
    raw = get(f"{RAW}/siderolabs/talos/{tag}/hack/release.toml")
    if raw is None:
        return None
    notes = tomllib.loads(raw)["notes"]
    return [{"section": n["title"].strip(), "sha256": digest(n["description"]), "text": n["description"]} for n in notes.values()]


def kubernetes(minor):
    """The entries of "Urgent Upgrade Notes" of the first release of a minor, by pull request."""
    raw = get(f"{RAW}/kubernetes/kubernetes/master/CHANGELOG/CHANGELOG-{minor}.md")
    if raw is None:
        return None
    return urgent(raw, minor)


def urgent(raw, minor):
    start = re.search(rf"^# v{re.escape(minor)}\.0\s*$", raw, re.M)
    if not start:
        return None
    body = re.split(r"^# v", raw[start.end():], maxsplit=1, flags=re.M)[0]
    found = re.search(r"^## Urgent Upgrade Notes\s*$(.*?)^## ", body, re.M | re.S)
    if not found:
        return []
    sections = []
    for entry in re.split(r"^ ?- (?=\S)", found.group(1), flags=re.M)[1:]:
        pulls = re.findall(r"\(\[#(\d+)\]\(", entry)
        if not pulls:
            sys.exit(f"an urgent note of Kubernetes {minor} names no pull request: {entry[:80]!r}")
        title = " ".join(re.sub(r"ACTION REQUIRED:?|\[Action Required\]", "", entry).replace("`", "").split())
        sections.append({"section": "#" + pulls[-1], "title": title[:100], "sha256": digest(entry), "text": entry})
    return sections


def path(product, minor):
    return OUTLINES / f"{product}-{minor}.json"


def update(product, minor, source, sections, reviewed):
    """Write the outline and return the sections that are not reviewed as they are."""
    file = path(product, minor)
    known = {}
    if file.exists():
        known = {s["section"]: s for s in json.loads(file.read_text())["sections"]}
    for s in sections:
        s["reviewed"] = s["sha256"] if reviewed else known.get(s["section"], {}).get("reviewed", "")
    # The outline holds hashes only: the text is upstream's.
    outline = [{key: value for key, value in s.items() if key != "text"} for s in sections]
    file.write_text(json.dumps(
        {"product": product, "minor": minor, "source": source, "sections": outline}, indent=2, ensure_ascii=False) + "\n")
    return [s for s in sections if s["reviewed"] != s["sha256"]]


def show(section):
    """What upstream says in a section, as a block that nothing in it can end."""
    text = section["text"].strip()
    fence = "`" * max(3, 1 + max(map(len, re.findall(r"`+", text)), default=0))
    print(f"\n{fence}\n{text}\n{fence}\n")


def newest_talos():
    """The newest tag of every Talos minor, release candidates included."""
    listed = json.loads(get("https://factory.talos.dev/versions"))
    newest = {}
    for tag in listed:
        # A minor's notes are those of its first release, or of the pre-releases before it.
        m = re.fullmatch(r"v1\.(\d+)\.0(?:-(alpha|beta|rc)\.(\d+))?", tag)
        if not m:
            continue
        order = (("alpha", "beta", "rc", None).index(m[2]), int(m[3] or 0))
        if int(m[1]) not in newest or order > newest[int(m[1])][0]:
            newest[int(m[1])] = (order, tag)
    return {minor: tag for minor, (_, tag) in newest.items()}


def check(text):
    todo = []
    have = {"talos": [], "kubernetes": []}
    for file in sorted(OUTLINES.glob("*.json")):
        product, minor = file.stem.split("-", 1)
        have[product].append(int(minor.split(".")[1]))

    tags = newest_talos()
    talos_minors = sorted(m for m in tags if m >= min(have["talos"]))
    kubernetes_minors = range(min(have["kubernetes"]), max(have["kubernetes"]) + 2)

    # All at once: a changelog of Kubernetes is megabytes long, and a dozen in turn take a minute.
    with concurrent.futures.ThreadPoolExecutor(max_workers=6) as pool:
        of_talos = pool.map(lambda minor: talos(tags[minor]), talos_minors)
        of_kubernetes = pool.map(lambda minor: kubernetes(f"1.{minor}"), kubernetes_minors)

    for minor, sections in zip(talos_minors, of_talos):
        unreviewed = update("talos", f"1.{minor}", tags[minor], sections or [], False)
        if unreviewed:
            todo.append((f"Talos 1.{minor}, from the notes of {tags[minor]}", unreviewed))

    for minor, sections in zip(kubernetes_minors, of_kubernetes):
        if sections is None:
            continue
        unreviewed = update("kubernetes", f"1.{minor}", f"1.{minor}.0", sections, False)
        if unreviewed:
            todo.append((f"Kubernetes 1.{minor}", unreviewed))

    for title, sections in todo:
        print(f"### {title}\n")
        for s in sections:
            state = "changed since it was reviewed" if s["reviewed"] else "new"
            print(f"- [ ] {s['section']} {s.get('title', '')}".rstrip() + f" ({state})")
            if text:
                show(s)
        print()


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("product", choices=["talos", "kubernetes", "check"])
    parser.add_argument("release", nargs="?")
    what = parser.add_mutually_exclusive_group()
    what.add_argument("--reviewed", action="store_true")
    what.add_argument("--text", action="store_true")
    args = parser.parse_args()

    if args.product == "check":
        if args.reviewed:
            parser.error("--reviewed needs the release that was reviewed")
        return check(args.text)
    if not args.release:
        parser.error("which release?")

    minor = ".".join(args.release.lstrip("v").split(".")[:2])
    sections = talos(args.release) if args.product == "talos" else kubernetes(minor)
    if sections is None:
        sys.exit(f"there are no notes of {args.product} {args.release}")
    for s in update(args.product, minor, args.release, sections, args.reviewed):
        print(f"unreviewed: {s['section']} {s.get('title', '')}")
        if args.text:
            show(s)


if __name__ == "__main__":
    main()
