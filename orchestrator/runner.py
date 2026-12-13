"""
runner.py : exécute un run de DAG.

Pour chaque tâche :
  - attend que les tâches amont soient terminées, puis applique la trigger rule ;
  - lance la fonction dans un sous-processus (c'est ce qui permet de la tuer au timeout) ;
  - relance en cas d'échec (retries, délai, backoff) ;
  - écrit chaque changement d'état dans la base (reprise possible).

États d'une tâche : pending, running, up_for_retry, success, failed, skipped, upstream_failed.
"""
from __future__ import annotations

import json
import logging
import multiprocessing
import sys
import threading
import time
import traceback
import warnings
from concurrent.futures import FIRST_COMPLETED, ThreadPoolExecutor, wait
from pathlib import Path

from orchestrator.core import DAG, Context, NonRetryableError, Task, TaskTimeout

log = logging.getLogger("orchestrator")

TERMINAUX = {"success", "failed", "skipped", "upstream_failed"}


# ---------------------------------------------------------------------------
# Sous-processus : une tentative d'une tâche
# ---------------------------------------------------------------------------
def _enfant(func, ctx: Context, envoi, fichier_log: str) -> None:
    """Exécuté dans le sous-processus. Envoie ("ok", json) ou ("err", type, message, trace, relancable)."""
    try:
        racine = logging.getLogger()
        racine.handlers = []
        racine.setLevel(logging.INFO)
        fmt = logging.Formatter("%(asctime)s %(levelname)s %(name)s : %(message)s")
        for h in (logging.FileHandler(fichier_log, encoding="utf-8"), logging.StreamHandler(sys.stdout)):
            h.setFormatter(fmt)
            racine.addHandler(h)
        resultat = func(ctx)
        envoi.send(("ok", json.dumps(resultat)))
    except NonRetryableError as exc:
        logging.getLogger("orchestrator").error("Erreur définitive : %s", exc)
        envoi.send(("err", type(exc).__name__, str(exc), traceback.format_exc(), False))
    except BaseException as exc:  # noqa: BLE001 : on veut tout remonter au parent
        logging.getLogger("orchestrator").error("Échec : %s", exc)
        envoi.send(("err", type(exc).__name__, str(exc), traceback.format_exc(), True))
    finally:
        envoi.close()


def _tentative(task: Task, ctx: Context, fichier_log: Path):
    """Lance une tentative dans un sous-processus. Renvoie ("ok", resultat) ou ("err", msg, relancable)."""
    mp = multiprocessing.get_context("fork")
    recv, envoi = mp.Pipe(duplex=False)
    with warnings.catch_warnings():
        warnings.simplefilter("ignore", DeprecationWarning)
        proc = mp.Process(target=_enfant, args=(task.func, ctx, envoi, str(fichier_log)), daemon=True)
        proc.start()
    envoi.close()  # côté parent : sans ça, on ne détecterait jamais la fin du sous-processus
    try:
        if not recv.poll(task.timeout):
            proc.kill()
            return ("err", f"Timeout : {task.name} dépasse {task.timeout} s", True)
        try:
            msg = recv.recv()
        except EOFError:
            proc.join(1)
            return ("err", f"Le processus s'est arrêté sans résultat (code {proc.exitcode})", True)
        if msg[0] == "ok":
            return ("ok", json.loads(msg[1]))
        _, nom, texte, trace, relancable = msg
        return ("err", f"{nom}: {texte}", relancable)
    finally:
        recv.close()
        proc.join(2)
        if proc.is_alive():
            proc.kill()
            proc.join()


# ---------------------------------------------------------------------------
# Une tâche avec ses tentatives
# ---------------------------------------------------------------------------
def _executer_tache(dag: DAG, task: Task, store, run_id: str, run_date: str, params: dict,
                    resultats: dict, dossier_logs: Path) -> dict:
    dossier = dossier_logs / dag.dag_id / run_id / task.name
    dossier.mkdir(parents=True, exist_ok=True)
    total = task.retries + 1
    for essai in range(1, total + 1):
        store.set_task(run_id, task.name, "running", try_number=essai, started=True)
        log.info("[%s] %s : tentative %d/%d", dag.dag_id, task.name, essai, total)
        ctx = Context(dag.dag_id, run_id, run_date, dict(params), task.name, essai, dict(resultats))
        statut = _tentative(task, ctx, dossier / f"tentative_{essai}.log")
        if statut[0] == "ok":
            store.set_task(run_id, task.name, "success", result=statut[1], ended=True)
            log.info("[%s] %s : SUCCESS", dag.dag_id, task.name)
            return {"state": "success", "result": statut[1], "error": None}
        _, message, relancable = statut
        if relancable and essai < total:
            delai = task.retry_delay * (2 ** (essai - 1) if task.backoff else 1)
            store.set_task(run_id, task.name, "up_for_retry", error=message)
            log.warning("[%s] %s : échec (%s). Nouvelle tentative dans %.1f s", dag.dag_id, task.name, message, delai)
            time.sleep(delai)
            continue
        store.set_task(run_id, task.name, "failed", error=message, ended=True)
        log.error("[%s] %s : FAILED (%s)", dag.dag_id, task.name, message)
        return {"state": "failed", "result": None, "error": message}
    raise RuntimeError("inatteignable")


# ---------------------------------------------------------------------------
# Trigger rules
# ---------------------------------------------------------------------------
def _decision(regle: str, amont: list[str]) -> str:
    """Renvoie 'run', 'skipped' ou 'upstream_failed' selon l'état des tâches amont (toutes terminées)."""
    if not amont or regle == "all_done":
        return "run"
    echec = any(s in ("failed", "upstream_failed") for s in amont)
    saute = any(s == "skipped" for s in amont)
    if regle == "none_failed":
        return "upstream_failed" if echec else "run"
    # all_success
    if echec:
        return "upstream_failed"
    return "skipped" if saute else "run"


# ---------------------------------------------------------------------------
# Un run complet
# ---------------------------------------------------------------------------
def run_dag(dag: DAG, run_date: str, store, params: dict | None = None, resume_run_id: str | None = None,
            max_workers: int = 1, dossier_logs: str | Path = "logs") -> dict:
    """
    Exécute le DAG pour la date logique `run_date`.
    Avec resume_run_id : reprend un run existant, les tâches déjà réussies ne sont PAS relancées.
    Renvoie {"run_id", "state", "tasks": {nom: état}}.
    """
    dag.validate()
    dossier_logs = Path(dossier_logs)
    ordre = dag.order()

    if resume_run_id:
        run = store.get_run(resume_run_id)
        if not run or run["dag_id"] != dag.dag_id:
            raise ValueError(f"Run introuvable pour ce DAG : {resume_run_id}")
        run_id, run_date, params = run["run_id"], run["run_date"], run["params"]
        store.update_run(run_id, "running")
        anciens = store.task_states(run_id)
        log.info("[%s] REPRISE du run %s", dag.dag_id, run_id)
    else:
        params = {**dag.params, **(params or {})}
        run_id = store.create_run(dag.dag_id, run_date, params)
        anciens = {}
        log.info("[%s] Début du run %s (date logique %s)", dag.dag_id, run_id, run_date)

    etats = {n: "pending" for n in ordre}
    resultats: dict = {}
    for nom, info in anciens.items():
        if info["state"] == "success" and nom in etats:
            etats[nom] = "success"
            resultats[nom] = info["result"]
    for nom in ordre:  # tâches non réussies : on repart de zéro
        if etats[nom] != "success":
            store.set_task(run_id, nom, "pending", try_number=0)

    def appliquer_branche(task: Task, retour) -> str | None:
        """Saute les suites non choisies. Renvoie un message d'erreur si le retour est invalide."""
        choisies = {retour} if isinstance(retour, str) else set(retour or [])
        suites = set(dag.downstream(task.name))
        inconnues = choisies - suites
        if inconnues:
            return f"La branche '{task.name}' renvoie {sorted(inconnues)} qui ne sont pas ses suites {sorted(suites)}"
        for s in suites - choisies:
            if etats[s] == "pending":
                etats[s] = "skipped"
                store.set_task(run_id, s, "skipped", ended=True)
                log.info("[%s] %s : SKIPPED (branche non choisie)", dag.dag_id, s)
        return None

    for nom in ordre:  # reprise : on rejoue l'effet des branches déjà réussies
        if etats[nom] == "success" and dag.tasks[nom].branch:
            appliquer_branche(dag.tasks[nom], resultats[nom])

    with ThreadPoolExecutor(max_workers=max_workers) as pool:
        en_cours: dict = {}
        while True:
            for nom in ordre:
                if etats[nom] != "pending":
                    continue
                task = dag.tasks[nom]
                amont = [etats[u] for u in task.upstream]
                if not all(s in TERMINAUX for s in amont):
                    continue
                decision = _decision(task.trigger_rule, amont)
                if decision == "run":
                    etats[nom] = "queued"
                    fut = pool.submit(_executer_tache, dag, task, store, run_id, run_date, params,
                                      dict(resultats), dossier_logs)
                    en_cours[fut] = nom
                else:
                    etats[nom] = decision
                    store.set_task(run_id, nom, decision, ended=True)
                    log.info("[%s] %s : %s", dag.dag_id, nom, decision.upper())
            if not en_cours:
                break
            finies, _ = wait(list(en_cours), return_when=FIRST_COMPLETED)
            for fut in finies:
                nom = en_cours.pop(fut)
                sortie = fut.result()
                task = dag.tasks[nom]
                if sortie["state"] == "success" and task.branch:
                    erreur = appliquer_branche(task, sortie["result"])
                    if erreur:
                        sortie = {"state": "failed", "result": None, "error": erreur}
                        store.set_task(run_id, nom, "failed", error=erreur, ended=True)
                etats[nom] = sortie["state"]
                if sortie["state"] == "success":
                    resultats[nom] = sortie["result"]
                elif dag.on_failure:
                    try:
                        dag.on_failure({"dag_id": dag.dag_id, "run_id": run_id, "task_id": nom,
                                        "run_date": run_date, "error": sortie["error"]})
                    except Exception as exc:  # noqa: BLE001
                        log.warning("on_failure a échoué : %s", exc)

    final = "success" if all(s in ("success", "skipped") for s in etats.values()) else "failed"
    store.update_run(run_id, final)
    log.info("[%s] Run %s terminé : %s", dag.dag_id, run_id, final.upper())
    return {"run_id": run_id, "state": final, "tasks": dict(etats)}
