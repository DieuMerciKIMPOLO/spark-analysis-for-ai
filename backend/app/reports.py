"""Génération du rapport journalier à partir des fiches.

Fonctions pures : à partir d'une date et d'une liste de fiches, on
produit le rapport en Markdown (pour Confluence et l'archive versionnée)
et en HTML autonome (pour le service de lecture `rapports`).

La fiche est le cœur du rapport : lien complet vers le log dans le
Spark History, classification (vert / erreur), et si erreur, la cause
et la solution proposées par le modèle Mistral.
"""

from __future__ import annotations

import html


def _split(fiches: list[dict]) -> tuple[list[dict], list[dict]]:
    errors = [f for f in fiches if f["status"] == "error"]
    oks = [f for f in fiches if f["status"] == "ok"]
    return oks, errors


def build_markdown(date: str, fiches: list[dict]) -> str:
    oks, errors = _split(fiches)
    lines = [
        f"# Rapport d'analyse Spark — {date}",
        "",
        f"{len(fiches)} log(s) analysé(s) par le workflow Mistral `spark-log-analysis` : "
        f"**{len(oks)} au vert**, **{len(errors)} en erreur**.",
        "",
    ]
    if errors:
        lines += ["## Logs en erreur", ""]
        for fiche in errors:
            lines += [
                f"### ❌ {fiche['name']}",
                "",
                f"- **Log** : [{fiche['app_id']}]({fiche['history_url']})",
                f"- **Erreur** : {fiche['error']}",
                f"- **Solution** : {fiche['solution']}",
                "",
            ]
    if oks:
        lines += ["## Logs au vert", ""]
        for fiche in oks:
            lines.append(f"- ✅ [{fiche['name']}]({fiche['history_url']})")
        lines.append("")
    if not fiches:
        lines += ["Aucun log analysé ce jour.", ""]
    return "\n".join(lines)


def build_html(date: str, fiches: list[dict]) -> str:
    oks, errors = _split(fiches)
    parts = [
        "<!DOCTYPE html>",
        '<html lang="fr"><head><meta charset="utf-8">',
        f"<title>Rapport d'analyse Spark — {html.escape(date)}</title>",
        "<style>body{font-family:system-ui,sans-serif;max-width:56rem;margin:2rem auto;padding:0 1rem}"
        ".ok{color:#137333}.error{color:#b3261e}article{border:1px solid #ddd;border-radius:.5rem;"
        "padding:1rem;margin:1rem 0}</style></head><body>",
        f"<h1>Rapport d'analyse Spark — {html.escape(date)}</h1>",
        f"<p>{len(fiches)} log(s) analysé(s) : <strong>{len(oks)} au vert</strong>, "
        f"<strong>{len(errors)} en erreur</strong>.</p>",
    ]
    for fiche in errors:
        parts += [
            "<article>",
            f'<h2 class="error">❌ {html.escape(fiche["name"])}</h2>',
            f'<p><strong>Log</strong> : <a href="{html.escape(fiche["history_url"])}">{html.escape(fiche["app_id"])}</a></p>',
            f"<p><strong>Erreur</strong> : {html.escape(fiche['error'] or '')}</p>",
            f"<p><strong>Solution</strong> : {html.escape(fiche['solution'] or '')}</p>",
            "</article>",
        ]
    if oks:
        parts.append("<h2>Logs au vert</h2><ul>")
        for fiche in oks:
            parts.append(
                f'<li class="ok">✅ <a href="{html.escape(fiche["history_url"])}">{html.escape(fiche["name"])}</a></li>'
            )
        parts.append("</ul>")
    parts.append("</body></html>")
    return "\n".join(parts)


def build_index_html(reports: list[dict]) -> str:
    items = "\n".join(
        f'<li><a href="{html.escape(r["date"])}.html">{html.escape(r["date"])}</a> — '
        f'{r["fiche_count"]} log(s), {r["error_count"]} en erreur</li>'
        for r in reports
    )
    return (
        "<!DOCTYPE html>\n<html lang=\"fr\"><head><meta charset=\"utf-8\">"
        "<title>Rapports d'analyse Spark</title>"
        "<style>body{font-family:system-ui,sans-serif;max-width:56rem;margin:2rem auto;padding:0 1rem}</style>"
        "</head><body><h1>Rapports d'analyse Spark</h1>"
        f"<ul>{items}</ul></body></html>"
    )
