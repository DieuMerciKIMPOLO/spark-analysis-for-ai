"""Extraction d'un extrait texte significatif depuis un event log Spark.

L'event log est un JSON ligne par ligne (événements `SparkListener*`),
sérialisé par `JsonProtocol` de Spark. Ce module en tire un extrait
compact et fidèle pour le workflow Mistral :

- l'en-tête : nom de l'application, compteurs de jobs ;
- les échecs de jobs (`Job Result` → `Exception` : `Message` +
  `Stack Trace`) ;
- les échecs de tâches : dans un VRAI event log, les champs d'un
  `ExceptionFailure` sont À PLAT dans `Task End Reason`
  (`Class Name`, `Description`, `Stack Trace`, `Full Stack Trace`) —
  il n'existe pas d'objet imbriqué « Exception Failure » ;
- les échecs de stages (`Stage Info` → `Failure Reason`) ;
- les faits de complétude du log : aucun job soumis, job sans
  événement de fin, absence de `SparkListenerApplicationEnd`.

Ce n'est **pas** une classification : aucune décision vert/erreur
n'est prise ici. Mais l'extrait doit refléter fidèlement ce que
l'event log contient — y compris quand l'échec est survenu AVANT la
soumission d'un job (par exemple une lecture de fichier absent) :
dans ce cas l'event log ne contient ni réussite ni échec de job, et
l'extrait le dit, au lieu d'affirmer seulement « aucun échec ».
L'extrait est tronqué à `max_chars` en gardant en priorité les
signaux d'échec.
"""

from __future__ import annotations

import json

MAX_STACK_LINES = 12


def _exception_block(prefix: str, exception: dict) -> str | None:
    """Formate un bloc d'exception au format `Job Result` de Spark.

    Forme réelle (`SparkListenerJobEnd` → `Job Result` → `Exception`) :
    `Message` + `Stack Trace` (liste d'objets `Declaring Class`,
    `Method Name`, `File Name`, `Line Number`).
    """
    if not isinstance(exception, dict):
        return None
    message = (exception.get("Message") or "").strip()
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
    return "\n".join(lines)


def _task_failure_block(prefix: str, reason: dict) -> str | None:
    """Formate un bloc d'échec de tâche depuis `Task End Reason`.

    Forme réelle Spark (`JsonProtocol.taskEndReasonToJson`) : les
    champs sont à plat dans `Task End Reason`. Pour `ExceptionFailure` :
    `Class Name`, `Description`, `Stack Trace`, `Full Stack Trace`.
    Pour `FetchFailed` : `Message`. Pour `ExecutorLostFailure` :
    `Executor ID`.
    """
    kind = reason.get("Reason")
    if kind == "ExceptionFailure":
        class_name = (reason.get("Class Name") or "").strip()
        description = (reason.get("Description") or "").strip()
        message = ": ".join(part for part in (class_name, description) if part)
        if not message:
            # Repli : la première ligne de la pile complète porte
            # en général « classe: message ».
            full_stack = (reason.get("Full Stack Trace") or "").strip()
            message = full_stack.splitlines()[0].strip() if full_stack else ""
        if not message:
            return None
        lines = [f"{prefix}: {message}"]
        stack = reason.get("Stack Trace") or []
        for entry in stack[:MAX_STACK_LINES]:
            if isinstance(entry, dict):
                decl = entry.get("Declaring Class", "")
                method = entry.get("Method Name", "")
                file_name = entry.get("File Name", "")
                line_no = entry.get("Line Number", "")
                lines.append(f"\tat {decl}.{method}({file_name}:{line_no})")
        if not stack:
            full_stack = (reason.get("Full Stack Trace") or "").strip()
            if full_stack:
                lines.extend(full_stack.splitlines()[1 : MAX_STACK_LINES + 1])
        return "\n".join(lines)
    if kind == "FetchFailed":
        message = (reason.get("Message") or "").strip()
        if message:
            return f"{prefix}: échec de récupération (fetch failed) : {message[:500]}"
        return None
    if kind == "ExecutorLostFailure":
        executor_id = reason.get("Executor ID")
        if executor_id is not None:
            return f"{prefix}: executor perdu (id {executor_id})"
        return None
    return None


def extract_excerpt(event_log_text: str, app_name: str = "", max_chars: int = 12_000) -> str:
    """Construit l'extrait texte d'un event log, prêt pour le modèle."""
    header: list[str] = []
    failures: list[str] = []
    seen: set[str] = set()
    jobs_started = 0
    jobs_finished = 0
    jobs_failed = 0
    app_ended = False
    spark_version = "?"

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
        if kind == "SparkListenerLogStart":
            # La version Spark est portée par l'événement d'ouverture
            # du log, pas par SparkListenerApplicationStart.
            spark_version = event.get("Spark Version", spark_version)
        elif kind == "SparkListenerApplicationStart":
            header.append(f"Application: {event.get('App Name', app_name)} (Spark {spark_version})")
        elif kind == "SparkListenerApplicationEnd":
            app_ended = True
        elif kind == "SparkListenerJobStart":
            jobs_started += 1
        elif kind == "SparkListenerJobEnd":
            result = event.get("Job Result") or {}
            if result.get("Result") == "JobFailed":
                jobs_failed += 1
                add_failure(_exception_block(f"Job {event.get('Job ID')} failed", result.get("Exception") or {}))
            else:
                jobs_finished += 1
        elif kind == "SparkListenerTaskEnd":
            reason = event.get("Task End Reason") or {}
            add_failure(_task_failure_block(f"Task failure (stage {event.get('Stage ID')})", reason))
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
        if jobs_started == 0:
            # Fait fidèle, fréquent quand l'échec survient avant la
            # soumission d'un job (lecture d'un fichier absent, erreur
            # d'analyse) : l'event log ne contient ni réussite ni
            # échec de job — le dire, plutôt qu'un « aucun échec »
            # qui se lit comme un succès.
            parts.append(
                "Aucun échec de job ou de tâche dans l'event log, mais aucun job n'a été soumis : "
                "l'application s'est terminée sans exécuter de job."
            )
        else:
            parts.append("Aucun échec de job ou de tâche dans l'event log.")
    jobs_unfinished = jobs_started - jobs_finished - jobs_failed
    if jobs_unfinished > 0:
        parts.append(
            f"{jobs_unfinished} job(s) soumis sans événement de fin (SparkListenerJobEnd absent) : "
            "leur issue n'est pas enregistrée dans l'event log."
        )
    if not app_ended:
        parts.append(
            "L'event log ne contient pas d'événement SparkListenerApplicationEnd : "
            "l'application ne s'est pas terminée proprement (arrêt brutal du processus possible)."
        )
    text = "\n".join(parts)
    if len(text) > max_chars:
        text = text[:max_chars] + "\n[... extrait tronqué ...]"
    return text
