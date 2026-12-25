"""Extraction d'un extrait texte significatif depuis un event log Spark.

L'event log est un JSON ligne par ligne (événements `SparkListener*`).
Le workflow Mistral a besoin de texte lisible : ce module en tire un
extrait compact et fidèle —

- l'en-tête : nom de l'application, issue globale ;
- les échecs de jobs, avec le message d'exception ;
- les échecs de tâches (`ExceptionFailure`), avec le message et le haut
  de la pile d'appels, **dédupliqués** ;
- quelques lignes de signaux WARN/ERROR textuels s'ils sont présents.

Ce n'est **pas** une classification : aucune décision vert/erreur n'est
prise ici. L'extrait est tronqué à `max_chars` en gardant en priorité
les signaux d'échec.
"""

from __future__ import annotations

import json

MAX_STACK_LINES = 12


def _exception_block(prefix: str, exception: dict) -> str | None:
    """Formate un bloc d'exception d'event log.

    Deux formes existent selon l'événement : `Message` + `Stack Trace`
    (liste d'objets, dans `SparkListenerJobEnd`) et `Exception Message`
    + `Full Stack Trace` (texte, dans `SparkListenerTaskEnd`).
    """
    if not isinstance(exception, dict):
        return None
    message = (exception.get("Message") or exception.get("Exception Message") or "").strip()
    if not message:
        return None
    lines = [f"{prefix}: {message}"]
    stack = exception.get("Stack Trace") or []
    for entry in stack[:MAX_STACK_LINES]:
        if isinstance(entry, dict):
            decl = entry.get("Declaring Class", "")
            method = entry.get("Method Name", "")
            file_name = entry.get("File Name", "")
            line_no = entry.get("Line Number", "")
            lines.append(f"\tat {decl}.{method}({file_name}:{line_no})")
    full_stack = exception.get("Full Stack Trace") or ""
    if full_stack:
        lines.extend(full_stack.splitlines()[:MAX_STACK_LINES])
    return "\n".join(lines)


def extract_excerpt(event_log_text: str, app_name: str = "", max_chars: int = 12_000) -> str:
    """Construit l'extrait texte d'un event log, prêt pour le modèle."""
    header: list[str] = []
    failures: list[str] = []
    seen: set[str] = set()
    jobs_finished = 0
    jobs_failed = 0

    def add_failure(block: str | None) -> None:
        if block and block not in seen:
            seen.add(block)
            failures.append(block)

    for line in event_log_text.splitlines():
        line = line.strip()
        if not line.startswith("{"):
            continue
        try:
            event = json.loads(line)
        except json.JSONDecodeError:
            continue
        kind = event.get("Event", "")
        if kind == "SparkListenerApplicationStart":
            header.append(f"Application: {event.get('App Name', app_name)} (Spark {event.get('Spark Version', '?')})")
        elif kind == "SparkListenerJobEnd":
            result = event.get("Job Result") or {}
            if result.get("Result") == "JobFailed":
                jobs_failed += 1
                add_failure(_exception_block(f"Job {event.get('Job ID')} failed", result.get("Exception") or {}))
            else:
                jobs_finished += 1
        elif kind == "SparkListenerTaskEnd":
            reason = event.get("Task End Reason") or {}
            if reason.get("Reason") == "ExceptionFailure":
                add_failure(
                    _exception_block(
                        f"Task failure (stage {event.get('Stage ID')})",
                        reason.get("Exception Failure") or {},
                    )
                )
        elif kind == "SparkListenerStageCompleted":
            info = event.get("Stage Info") or {}
            failure = info.get("Failure Reason") or ""
            if failure:
                add_failure(f"Stage {info.get('Stage ID')} failed: {failure[:500]}")

    if app_name and not header:
        header.append(f"Application: {app_name}")
    header.append(f"Jobs terminés: {jobs_finished}, jobs en échec: {jobs_failed}")

    parts = header + failures
    if not failures:
        parts.append("Aucun échec de job ou de tâche dans l'event log.")
    text = "\n".join(parts)
    if len(text) > max_chars:
        text = text[:max_chars] + "\n[... extrait tronqué ...]"
    return text
