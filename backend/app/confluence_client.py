"""Client Confluence — publication automatique des rapports journaliers.

Après chaque analyse, le backend publie la page du jour dans un
espace Confluence (produit Atlassian, conteneur du profil Compose
`confluence`) via son API REST :

- recherche de la page par titre dans l'espace
  (`GET /rest/api/content?spaceKey=…&title=…`) ;
- création si elle est absente (`POST /rest/api/content`) ;
- mise à jour si elle existe (`PUT /rest/api/content/{id}`, avec le
  numéro de version incrémenté, comme l'exige l'API).

Le contenu publié est le Markdown produit par `reports.py`, converti
au **format de stockage** de Confluence (XHTML) par
`markdown_to_storage` — conversion volontairement simple et assumée :
titres, paragraphes, listes à puces, gras, italique, code en ligne et
liens. Le Markdown des rapports ne contient que ces constructions.

Authentification : Basic (utilisateur + jeton d'API / mot de passe)
quand un utilisateur est configuré, sinon Bearer (jeton d'accès
personnel Confluence Server / Data Center).

Échec doux et explicite, jamais silencieux : `publish_report` ne lève
jamais d'exception. Elle retourne toujours un statut —

- `skipped`   : identifiants ou espace non configurés ;
- `published` : page créée ;
- `updated`   : page existante mise à jour ;
- `error`     : Confluence injoignable ou réponse en erreur (détail).

L'analyse réussit donc avec ou sans Confluence : c'est un canal de
lecture supplémentaire, pas un maillon critique de la chaîne.
"""

from __future__ import annotations

import base64
import html
import re

import httpx


class ConfluenceError(RuntimeError):
    """Confluence est injoignable ou a répondu une erreur."""


# ---------------------------------------------------------------------------
# Conversion Markdown → format de stockage Confluence (XHTML).
# Simple et assumée : seules les constructions présentes dans les
# rapports générés par reports.py sont prises en charge.
# ---------------------------------------------------------------------------
_HEADING_RE = re.compile(r"^(#{1,6})\s+(.*)$")
_LINK_RE = re.compile(r"\[([^\]]+)\]\(([^)\s]+)\)")
_BOLD_RE = re.compile(r"\*\*([^*]+)\*\*")
_ITALIC_RE = re.compile(r"(?<!\*)\*([^*\n]+)\*(?!\*)")
_CODE_RE = re.compile(r"`([^`]+)`")


def _escape(text: str) -> str:
    """Échappe &, <, > pour un nœud texte XHTML (les guillemets et
    apostrophes n'ont pas à l'être hors attribut ; les URLs des
    rapports sont générées par le backend, jamais saisies)."""
    return html.escape(text, quote=False)


def _inline(escaped_text: str) -> str:
    """Applique les formats en ligne sur du texte déjà échappé HTML."""
    text = _LINK_RE.sub(r'<a href="\2">\1</a>', escaped_text)
    text = _BOLD_RE.sub(r"<strong>\1</strong>", text)
    text = _ITALIC_RE.sub(r"<em>\1</em>", text)
    text = _CODE_RE.sub(r"<code>\1</code>", text)
    return text


def markdown_to_storage(markdown: str) -> str:
    """Convertit le Markdown d'un rapport en XHTML de stockage Confluence."""
    blocks: list[str] = []
    paragraph: list[str] = []
    items: list[str] = []

    def flush_paragraph() -> None:
        if paragraph:
            blocks.append(f"<p>{_inline(' '.join(paragraph))}</p>")
            paragraph.clear()

    def flush_list() -> None:
        if items:
            lis = "".join(f"<li>{_inline(item)}</li>" for item in items)
            blocks.append(f"<ul>{lis}</ul>")
            items.clear()

    for raw_line in markdown.splitlines():
        line = raw_line.strip()
        if not line:
            flush_paragraph()
            flush_list()
            continue
        heading = _HEADING_RE.match(line)
        if heading:
            flush_paragraph()
            flush_list()
            level = len(heading.group(1))
            blocks.append(f"<h{level}>{_inline(_escape(heading.group(2)))}</h{level}>")
            continue
        if line.startswith("- "):
            flush_paragraph()
            items.append(_escape(line[2:]))
            continue
        flush_list()
        paragraph.append(_escape(line))
    flush_paragraph()
    flush_list()
    return "\n".join(blocks)


class ConfluenceClient:
    def __init__(
        self,
        base_url: str,
        user: str,
        api_token: str,
        space_key: str,
        parent_title: str = "",
        timeout_s: float = 5.0,
        client: httpx.Client | None = None,
    ) -> None:
        self.base_url = base_url.rstrip("/")
        self.user = user
        self.api_token = api_token
        self.space_key = space_key
        self.parent_title = parent_title
        self.timeout_s = timeout_s
        # trust_env=False : le backend joint un service interne ou local,
        # il ne doit pas dépendre des variables de proxy de l'environnement.
        # Délai court : un Confluence absent ne doit pas ralentir l'analyse.
        self._client = client or httpx.Client(timeout=timeout_s, trust_env=False)

    @property
    def configured(self) -> bool:
        # Jeton + espace requis ; l'utilisateur est optionnel (Basic
        # avec utilisateur, Bearer pour un jeton d'accès personnel).
        return bool(self.api_token.strip() and self.space_key.strip())

    def _headers(self) -> dict[str, str]:
        if self.user.strip():
            credentials = base64.b64encode(f"{self.user}:{self.api_token}".encode("utf-8")).decode("ascii")
            return {"Authorization": f"Basic {credentials}", "Content-Type": "application/json"}
        return {"Authorization": f"Bearer {self.api_token}", "Content-Type": "application/json"}

    def _request(self, method: str, path: str, **kwargs) -> dict:
        try:
            response = self._client.request(method, f"{self.base_url}{path}", headers=self._headers(), **kwargs)
            response.raise_for_status()
        except httpx.HTTPError as exc:
            raise ConfluenceError(f"Confluence injoignable ({self.base_url}) : {exc}") from exc
        if not response.content:
            return {}
        return response.json()

    def _find_page(self, title: str) -> dict | None:
        payload = self._request(
            "GET",
            "/rest/api/content",
            params={"spaceKey": self.space_key, "title": title, "expand": "version"},
        )
        results = payload.get("results") or []
        return results[0] if results else None

    def publish_report(self, report_date: str, markdown: str) -> dict:
        """Crée ou met à jour la page du jour. Ne lève jamais d'exception."""
        if not self.configured:
            return {
                "status": "skipped",
                "detail": "Confluence non configuré (CONFLUENCE_API_TOKEN et "
                "CONFLUENCE_SPACE_KEY requis) : publication ignorée "
                "(le rapport reste consultable via /reports/ et l'API).",
            }
        title = f"Rapport d'analyse Spark — {report_date}"
        body = {
            "type": "page",
            "title": title,
            "space": {"key": self.space_key},
            "body": {"storage": {"value": markdown_to_storage(markdown), "representation": "storage"}},
        }
        try:
            existing = self._find_page(title)
            if existing is None:
                if self.parent_title.strip():
                    parent = self._find_page(self.parent_title.strip())
                    if parent is not None:
                        body["ancestors"] = [{"id": str(parent["id"])}]
                created = self._request("POST", "/rest/api/content", json=body)
                return {
                    "status": "published",
                    "detail": f"Page Confluence créée : « {title} » (espace {self.space_key})",
                    "title": title,
                    "url": self._page_url(created),
                }
            page_id = str(existing["id"])
            version = int(((existing.get("version") or {}).get("number")) or 1)
            updated = self._request(
                "PUT",
                f"/rest/api/content/{page_id}",
                json={"id": page_id, "version": {"number": version + 1}, **body},
            )
            return {
                "status": "updated",
                "detail": f"Page Confluence mise à jour : « {title} » (espace {self.space_key}, version {version + 1})",
                "title": title,
                "url": self._page_url(updated),
            }
        except ConfluenceError as exc:
            return {"status": "error", "detail": str(exc), "title": title}
        except Exception as exc:  # filet de sécurité : Confluence ne casse jamais l'analyse
            return {"status": "error", "detail": f"Publication Confluence en échec : {exc}", "title": title}

    def _page_url(self, payload: dict) -> str | None:
        links = payload.get("_links") or {}
        webui = links.get("webui")
        if not webui:
            return None
        base = links.get("base") or self.base_url
        return f"{base.rstrip('/')}{webui}"
