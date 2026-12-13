"""
scheduler.py : planification en arrière-plan.

Un thread vérifie régulièrement quels DAGs doivent démarrer.
  schedule = "@daily" | "@hourly" | "@minutely" | "every:N" (toutes les N secondes)

Pour "every:N" avec start_date, le scheduler simule le passage du temps : chaque déclenchement
traite le jour suivant (utile pour rejouer l'historique de 2009-2010 en quelques secondes).
Sans start_date, la date logique est la date du jour.
"""
from __future__ import annotations

import logging
import threading
import time
from datetime import date, datetime, timedelta

log = logging.getLogger("orchestrator")


def _intervalle(schedule: str) -> float:
    if schedule.startswith("every:"):
        return float(schedule.split(":", 1)[1])
    return {"@daily": 86400.0, "@hourly": 3600.0, "@minutely": 60.0}[schedule]


def _prochaine_borne(schedule: str, maintenant: float) -> float:
    """Prochain passage d'heure/minute/minuit pour les plannings calendaires."""
    dt = datetime.fromtimestamp(maintenant)
    if schedule == "@daily":
        nxt = (dt + timedelta(days=1)).replace(hour=0, minute=0, second=0, microsecond=0)
    elif schedule == "@hourly":
        nxt = (dt + timedelta(hours=1)).replace(minute=0, second=0, microsecond=0)
    else:
        nxt = (dt + timedelta(minutes=1)).replace(second=0, microsecond=0)
    return nxt.timestamp()


class Scheduler:
    def __init__(self, orchestrateur, tick: float = 0.5):
        self.orch = orchestrateur
        self.tick = tick
        self._stop = threading.Event()
        self._thread: threading.Thread | None = None
        self._actifs: dict[str, threading.Thread] = {}

    def _date_logique(self, dag) -> str:
        if dag.schedule and dag.schedule.startswith("every:") and dag.start_date:
            derniere = self.orch.store.last_run_date(dag.dag_id)
            if derniere is None:
                return dag.start_date
            return (date.fromisoformat(derniere) + timedelta(days=1)).isoformat()
        return date.today().isoformat()

    def _lancer(self, dag, jour: str) -> None:
        try:
            self.orch.trigger(dag.dag_id, jour, {"planifie": True})
        except Exception:  # noqa: BLE001
            log.exception("Le run planifié de %s a planté", dag.dag_id)

    def _boucle(self) -> None:
        planifies = [d for d in self.orch.dags.values() if d.schedule and not d.subscribes]
        prochain = {}
        for d in planifies:
            t0 = time.time()
            prochain[d.dag_id] = t0 if d.schedule.startswith("every:") else _prochaine_borne(d.schedule, t0)
            log.info("Planification : %s (%s)", d.dag_id, d.schedule)
        while not self._stop.is_set():
            maintenant = time.time()
            for d in planifies:
                if maintenant < prochain[d.dag_id]:
                    continue
                actif = self._actifs.get(d.dag_id)
                if actif and actif.is_alive():
                    log.warning("%s : run précédent encore en cours, déclenchement ignoré", d.dag_id)
                else:
                    jour = self._date_logique(d)
                    log.info("Déclenchement planifié de %s pour %s", d.dag_id, jour)
                    th = threading.Thread(target=self._lancer, args=(d, jour), daemon=True)
                    self._actifs[d.dag_id] = th
                    th.start()
                if d.schedule.startswith("every:"):
                    prochain[d.dag_id] = maintenant + _intervalle(d.schedule)
                else:
                    prochain[d.dag_id] = _prochaine_borne(d.schedule, maintenant)
            self._stop.wait(self.tick)

    def start(self) -> None:
        self._thread = threading.Thread(target=self._boucle, daemon=True, name="scheduler")
        self._thread.start()

    def stop(self, attendre: bool = True) -> None:
        self._stop.set()
        if self._thread:
            self._thread.join(5)
        if attendre:
            for th in list(self._actifs.values()):
                th.join(30)
