"""Tulis diagram lineage dbt (Mermaid) dari manifest ke docs/architecture/README.md.

Node test tidak ikut: lineage dibaca untuk alur data, test-nya ada di dbt docs.
Warna per layer (bronze, seed, silver, dim, fakta, mart). Tanpa subgraph: Mermaid sendiri yang
menyusun kolom dari arah dependensi, garisnya jauh lebih sedikit bersilangan.

    python scripts/lineage_mermaid.py [dbt/logistics_dwh/target/local/manifest.json]
"""
import json
import re
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
DOC = ROOT / "docs/architecture/README.md"
START, END = "<!-- lineage:start -->", "<!-- lineage:end -->"

# (kelas, judul kolom, warna isi, warna garis, warna teks)
LAYERS = [
    ("bronze", "Bronze (source)", "#f3e3d3", "#a0522d", "#3b1f0e"),
    ("seed", "Seed", "#ece6f7", "#6b4fa0", "#2a1a4a"),
    ("silver", "Silver", "#e3e8ef", "#5a6b85", "#1f2a3a"),
    ("dim", "Gold · dimensi", "#fbf1cc", "#b8860b", "#3d2c00"),
    ("fct", "Gold · fakta", "#fde2c4", "#c76a00", "#3d1f00"),
    ("mart", "Mart", "#d8f0dc", "#2e7d32", "#0f2e12"),
]


def layer(node):
    if node["resource_type"] == "source":
        return "bronze"
    if node["resource_type"] == "seed":
        return "seed"
    name = node["name"]
    if name.startswith("stg_"):
        return "silver"
    for prefix, key in (("dim_", "dim"), ("fct_", "fct"), ("mart_", "mart")):
        if name.startswith(prefix):
            return key
    raise ValueError(f"layer tidak dikenal: {name}")


def mermaid(manifest):
    nodes = {**manifest["sources"], **{k: v for k, v in manifest["nodes"].items()
                                        if v["resource_type"] in ("model", "seed")}}
    ident = {uid: re.sub(r"\W", "_", n["name"]) for uid, n in nodes.items()}
    label = {uid: (f"{n['source_name']}.{n['name']}" if n["resource_type"] == "source" else n["name"])
             for uid, n in nodes.items()}
    lines = ["flowchart LR"]
    for key, title, *_ in LAYERS:
        members = sorted(uid for uid, n in nodes.items() if layer(n) == key)
        if not members:
            continue
        lines += [f'    {ident[u]}["{label[u]}"]:::{key}' for u in members]
    edges = sorted({(ident[p], ident[c]) for c, n in nodes.items()
                    for p in n.get("depends_on", {}).get("nodes", []) if p in nodes})
    lines += [f"    {p} --> {c}" for p, c in edges]
    for key, _, fill, stroke, text in LAYERS:
        lines.append(f"    classDef {key} fill:{fill},stroke:{stroke},color:{text},stroke-width:1.5px")
    lines.append("    linkStyle default stroke:#7a8699,stroke-width:1.4px")
    return "\n".join(lines) + "\n"


def main():
    path = Path(sys.argv[1]) if len(sys.argv) > 1 else ROOT / "dbt/logistics_dwh/target/local/manifest.json"
    block = mermaid(json.loads(path.read_text(encoding="utf-8")))
    doc = DOC.read_text(encoding="utf-8")
    new = re.sub(re.escape(START) + r".*?" + re.escape(END),
                 f"{START}\n```mermaid\n{block}```\n{END}", doc, flags=re.S)
    if START not in doc:
        raise SystemExit(f"penanda {START} tidak ada di {DOC}")
    DOC.write_text(new, encoding="utf-8", newline="\n")
    print(f"lineage: {block.count('-->')} edge ditulis ke {DOC.relative_to(ROOT)}")


if __name__ == "__main__":
    main()
