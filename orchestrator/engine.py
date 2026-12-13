"""
engine.py : le chef d'orchestre. Il connaît tous les DAGs et gère
  - le déclenchement d'un run (trigger) et sa reprise (resume) ;
  - le backfill (rejouer une plage de dates, en sautant celles déjà réussies) ;
  - les événements entre DAGs (découplage : l'ingestion ne connaît pas la transformation).
"""
from __future__ import annotations

import logging
from datetime import date, timedelta

from orchestrator.runner import run_dag

log = logging.getLogger("orchestrator")


class Orchestrator:
    def __init__(self, dags: list, store, dossier_logs: str = "logs", max_workers: int = 1):
        self.dags = {d.dag_id: d for d in dags}
        self.store = store
        self.dossier_logs = dossier_logs
        self.max_workers = max_workers
        for d in dags:
            d.validate()

    def _dag(self, dag_id: str):
        if dag_id not in self.dags:
            raise KeyError(f"DAG inconnu : {dag_id} (connus : {sorted(self.dags)})")
        return self.dags[dag_id]

    def trigger(self, dag_id: str, run_date: str, params: dict | None = None, emit_events: bool = True) -> dict:
        res = run_dag(self._dag(dag_id), run_date, self.store, params,
                      max_workers=self.max_workers, dossier_logs=self.dossier_logs)
        if emit_events and res["state"] == "success":
            self._emettre(self._dag(dag_id), run_date)
        return res

    def resume(self, run_id: str, emit_events: bool = True) -> dict:
        run = self.store.get_run(run_id)
        if not run:
            raise KeyError(f"Run inconnu : {run_id}")
        dag = self._dag(run["dag_id"])
        res = run_dag(dag, run["run_date"], self.store, resume_run_id=run_id,
                      max_workers=self.max_workers, dossier_logs=self.dossier_logs)
        if emit_events and res["state"] == "success":
            self._emettre(dag, run["run_date"])
        return res

    def _emettre(self, dag, run_date: str) -> None:
        for evenement in dag.emits:
            for autre in self.dags.values():
                if evenement in autre.subscribes:
                    log.info("Événement '%s' (%s) -> déclenche %s", evenement, dag.dag_id, autre.dag_id)
                    self.trigger(autre.dag_id, run_date,
                                 {"declenche_par": dag.dag_id, "evenement": evenement})

    def backfill(self, dag_id: str, debut: str, fin: str, force: bool = False) -> dict:
        """Rejoue [debut, fin]. Idempotent : une date déjà réussie est sautée (sauf force=True)."""
        d, f = date.fromisoformat(debut), date.fromisoformat(fin)
        if d > f:
            raise ValueError(f"Plage invalide : {debut} > {fin}")
        faits, sautes, echecs = [], [], []
        jour = d
        while jour <= f:
            iso = jour.isoformat()
            if not force and self.store.has_success(dag_id, iso):
                log.info("[backfill %s] %s déjà traité : sauté", dag_id, iso)
                sautes.append(iso)
            else:
                res = self.trigger(dag_id, iso, {"backfill": True})
                (faits if res["state"] == "success" else echecs).append(iso)
            jour += timedelta(days=1)
        return {"executes": faits, "sautes": sautes, "echecs": echecs}
