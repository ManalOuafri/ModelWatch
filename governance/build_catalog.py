"""Catalogue de métadonnées ModelWatch (bloc S, T1.11 + T3.2, décision D-04).

Fusionne :
  - les colonnes et types lus dans le code (spark/common/contracts.py, bronze.py, quarantine.py),
    pour qu'un changement de contrat se retrouve automatiquement dans le catalogue ;
  - les métadonnées écrites à la main dans governance/catalog_meta.yml (propriétaire, source,
    qualité, rétention, données personnelles, lignage).

Sorties (versionnées) : governance/catalog.yml et governance/catalog.html (lisible dans un
navigateur, avec le lignage Bronze → Silver → Gold → serving → dashboards).

    python governance/build_catalog.py           # venv local (pyspark seulement, sans Java)
    python governance/build_catalog.py --check   # code 1 si catalog.yml n'est pas à jour

Contrôle : chaque table du contrat doit avoir sa fiche (Fini quand de T1.11), sinon code 1.
"""

from __future__ import annotations

import argparse
import html
import importlib
import os
import sys

import yaml

ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), ".."))
sys.path.insert(0, ROOT)

from spark.common.contracts import TABLES  # noqa: E402

HERE = os.path.dirname(os.path.abspath(__file__))
META = os.path.join(HERE, "catalog_meta.yml")
OUT_YML = os.path.join(HERE, "catalog.yml")
OUT_HTML = os.path.join(HERE, "catalog.html")

LAYER_ORDER = ["source", "mlflow", "bronze", "silver", "dim", "gold", "serving", "dashboard"]


def struct_columns(schema) -> list[dict]:
    return [
        {"nom": f.name, "type": f.dataType.simpleString(), "nullable": bool(f.nullable)}
        for f in schema.fields
    ]


def columns_for(name: str, meta: dict) -> tuple[list[dict], str]:
    if name in TABLES:
        return struct_columns(TABLES[name].schema), "spark/common/contracts.py"
    if meta.get("colonnes_from") in TABLES:
        src = meta["colonnes_from"]
        return struct_columns(TABLES[src].schema), f"spark/common/contracts.py ({src})"
    if "schema_from" in meta:
        mod = importlib.import_module(meta["schema_from"])
        schema = getattr(mod, "BRONZE_TRIPS", None) or getattr(mod, "QUARANTINE", None)
        if schema is None and hasattr(mod, "TLC_COLUMNS"):
            schema = mod.TLC_COLUMNS
        if schema is not None:
            return struct_columns(schema), meta["schema_from"].replace(".", "/") + ".py"
    if "colonnes" in meta:
        return [{"nom": k, "type": v, "nullable": True} for k, v in meta["colonnes"].items()], \
            "scripts/publish_serving.py"
    return [], "vue (voir scripts/publish_serving.py)"


def build() -> dict:
    meta = yaml.safe_load(open(META, encoding="utf-8"))
    missing = sorted(set(TABLES) - set(meta["tables"]))
    if missing:
        raise SystemExit(f"tables du contrat sans fiche dans catalog_meta.yml : {', '.join(missing)}")

    tables = {}
    for name, m in meta["tables"].items():
        cols, origin = columns_for(name, m)
        entry = {k: v for k, v in m.items() if k not in ("schema_from", "colonnes_from", "colonnes")}
        entry["couche"] = name.split(".")[0]
        entry["proprietaire"] = f"{m['proprietaire']} — {meta['blocs'][m['proprietaire']]}"
        entry["dans_le_contrat"] = name in TABLES
        if name in TABLES and TABLES[name].partition_by:
            entry["partition"] = list(TABLES[name].partition_by)
        entry["colonnes_origine"] = origin
        entry["colonnes"] = cols
        tables[name] = entry

    downstream: dict[str, list[str]] = {}
    for name, t in tables.items():
        for up in t.get("amont", []):
            downstream.setdefault(up, []).append(name)
    for tool, used in meta["consommateurs"].items():
        for t in used:
            downstream.setdefault(t, []).append(f"dashboard.{tool}")
    for name, t in tables.items():
        t["aval"] = sorted(downstream.get(name, []))

    return {
        "catalogue": "ModelWatch",
        "genere_par": "governance/build_catalog.py (ne pas éditer à la main : modifier catalog_meta.yml)",
        "blocs": meta["blocs"],
        "sources_externes": meta["sources_externes"],
        "consommateurs": meta["consommateurs"],
        "tables": tables,
    }


def mermaid(cat: dict) -> str:
    def nid(n: str) -> str:
        return n.replace(".", "_").replace("-", "_")

    lines = ["flowchart LR"]
    for name in list(cat["sources_externes"]) + list(cat["tables"]) + [f"dashboard.{c}" for c in cat["consommateurs"]]:
        lines.append(f'  {nid(name)}["{name}"]')
    for name, t in cat["tables"].items():
        for up in t.get("amont", []):
            lines.append(f"  {nid(up)} --> {nid(name)}")
    for tool, used in cat["consommateurs"].items():
        for t in used:
            lines.append(f"  {nid(t)} --> {nid('dashboard.' + tool)}")
    return "\n".join(lines)


def to_html(cat: dict) -> str:
    e = html.escape
    rows = []
    for name, t in cat["tables"].items():
        cols = "".join(
            f"<tr><td><code>{e(c['nom'])}</code></td><td>{e(c['type'])}</td>"
            f"<td>{'oui' if c['nullable'] else 'non'}</td></tr>" for c in t["colonnes"])
        fields = "".join(
            f"<dt>{e(k.replace('_', ' '))}</dt><dd>{e(', '.join(v) if isinstance(v, list) else str(v))}</dd>"
            for k, v in t.items() if k not in ("colonnes", "description"))
        perso = t.get("donnees_personnelles", "non")
        rows.append(
            f'<section id="{e(name)}"><h2><code>{e(name)}</code> <span class="tag {e(perso)}">'
            f"données personnelles : {e(perso)}</span></h2><p>{e(t.get('description', ''))}</p>"
            f"<dl>{fields}</dl>"
            + (f"<table><tr><th>Colonne</th><th>Type</th><th>Null ?</th></tr>{cols}</table>" if cols else "")
            + "</section>")
    toc = "".join(f'<li><a href="#{e(n)}">{e(n)}</a></li>' for n in cat["tables"])
    return f"""<!DOCTYPE html><html lang="fr"><head><meta charset="utf-8">
<title>Catalogue ModelWatch</title>
<script src="https://cdn.jsdelivr.net/npm/mermaid@10/dist/mermaid.min.js"></script>
<style>body{{font-family:system-ui,sans-serif;max-width:1100px;margin:2rem auto;padding:0 1rem;color:#1c1c1c}}
h2{{border-top:1px solid #ddd;padding-top:1rem}}dl{{display:grid;grid-template-columns:12rem 1fr;gap:.2rem 1rem}}
dt{{font-weight:600;color:#555}}table{{border-collapse:collapse;margin:.5rem 0 1rem}}td,th{{border:1px solid #ddd;padding:.2rem .6rem;text-align:left}}
.tag{{font-size:.7rem;padding:.15rem .5rem;border-radius:1rem;background:#e7f5ea;vertical-align:middle}}
.tag.pseudonymisees{{background:#fff3d6}}.tag.indirectes{{background:#fde2e2}}</style></head><body>
<h1>Catalogue de métadonnées — ModelWatch</h1>
<p>Généré par <code>governance/build_catalog.py</code> à partir de <code>spark/common/contracts.py</code> et de
<code>governance/catalog_meta.yml</code>. RGPD : voir <code>governance/rgpd.md</code>.</p>
<h2>Lignage</h2><pre class="mermaid">{e(mermaid(cat))}</pre>
<h2>Tables</h2><ul>{toc}</ul>{''.join(rows)}
<script>mermaid.initialize({{startOnLoad:true}});</script></body></html>"""


def main() -> int:
    p = argparse.ArgumentParser()
    p.add_argument("--check", action="store_true", help="vérifie que catalog.yml est à jour")
    args = p.parse_args()
    cat = build()
    text = yaml.safe_dump(cat, allow_unicode=True, sort_keys=False, width=120)
    if args.check:
        current = open(OUT_YML, encoding="utf-8").read() if os.path.exists(OUT_YML) else ""
        if current != text:
            print("catalog.yml n'est pas à jour : lancer python governance/build_catalog.py")
            return 1
        print("catalogue à jour")
        return 0
    open(OUT_YML, "w", encoding="utf-8").write(text)
    open(OUT_HTML, "w", encoding="utf-8").write(to_html(cat))
    print(f"{len(cat['tables'])} tables → {os.path.relpath(OUT_YML, ROOT)}, {os.path.relpath(OUT_HTML, ROOT)}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
