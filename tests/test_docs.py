"""Docs hygiene: the bilingual set must stay linked and cross-linked.

README.md / README.ru.md are the entry points; every document links its
translation and the README.  A broken relative link here is a real defect -
the docs are the product's interface for an operator reading them offline.
"""

import os
import re

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))


def markdown_files():
    for base, dirs, files in os.walk(ROOT):
        dirs[:] = [d for d in dirs
                   if not d.startswith(".") and d != "__pycache__"]
        for name in files:
            if name.endswith(".md"):
                yield os.path.join(base, name)


def test_all_relative_links_resolve():
    broken = []
    for path in markdown_files():
        for target in re.findall(r"\]\(([^)]+)\)", open(path).read()):
            if target.startswith(("http://", "https://", "mailto:")):
                continue
            clean = target.split("#")[0]
            if clean and not os.path.exists(os.path.join(os.path.dirname(path), clean)):
                broken.append((os.path.relpath(path, ROOT), target))
    assert broken == [], f"broken relative links: {broken}"


def test_every_doc_links_both_languages():
    """Each document offers its translation and a way back to the README."""
    missing = []
    for path in markdown_files():
        head = "\n".join(open(path).read().splitlines()[:8])
        name = os.path.relpath(path, ROOT)
        base = os.path.basename(name)
        sibling = (base[:-3] + ".ru.md" if not base.endswith(".ru.md")
                   else base[:-6] + ".md")
        if f"]({sibling})" not in head:
            missing.append((name, f"link to {sibling}"))
        if name.startswith("docs/") and "../README" not in head:
            missing.append((name, "link back to the README"))
    assert missing == [], f"documents without language/README navigation: {missing}"


def test_readmes_mirror_each_other():
    """Both READMEs carry the same section list and the same document index."""
    def sections(path):
        return [s.strip() for s in re.findall(r"^## (.+)$", open(path).read(), re.M)]

    en = sections(os.path.join(ROOT, "README.md"))
    ru = sections(os.path.join(ROOT, "README.ru.md"))
    assert len(en) == len(ru), (en, ru)

    def docs_linked(path):
        text = open(path).read()
        return sorted(set(re.findall(r"\((docs/[A-Za-z]+(?:\.ru)?\.md)\)", text)))

    assert docs_linked(os.path.join(ROOT, "README.md")) == \
           docs_linked(os.path.join(ROOT, "README.ru.md"))
    # every document, in both languages, is reachable from both READMEs
    for name in ("AGREEMENTS", "INSTALLATION", "CONFIG", "DASHBOARD"):
        for suffix in ("", ".ru"):
            assert f"docs/{name}{suffix}.md" in docs_linked(
                os.path.join(ROOT, "README.md"))
