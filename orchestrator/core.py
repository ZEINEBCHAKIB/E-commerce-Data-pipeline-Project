"""
core.py : les briques de base du moteur.

  DAG      : un ensemble de tâches reliées par des dépendances
  Task     : une fonction Python + ses règles (retries, timeout, trigger rule)
  Context  : ce que chaque tâche reçoit (date logique, paramètres, résultats des tâches amont)

Une tâche est une fonction `def ma_tache(ctx): ...` qui renvoie un résultat
sérialisable en JSON (c'est l'équivalent des XCom d'Airflow).
"""
from __future__ import annotations

import logging
from dataclasses import dataclass, field
from graphlib import CycleError, TopologicalSorter
from typing import Any, Callable

TRIGGER_RULES = ("all_success", "none_failed", "all_done")


class NonRetryableError(Exception):
    """Erreur définitive : inutile de relancer la tâche (données invalides, contrat violé...)."""


class TaskTimeout(Exception):
    """La tâche a dépassé le temps autorisé."""


@dataclass
class Context:
    dag_id: str
    run_id: str
    run_date: str                      # date logique AAAA-MM-JJ
    params: dict = field(default_factory=dict)
    task_name: str = ""
    try_number: int = 1                # numéro de la tentative en cours (1 = première)
    results: dict = field(default_factory=dict)

    def xcom(self, task_name: str) -> Any:
        """Résultat d'une tâche amont."""
        if task_name not in self.results:
            raise KeyError(f"Pas de résultat pour '{task_name}' (tâche pas encore réussie ?)")
        return self.results[task_name]

    @property
    def log(self) -> logging.Logger:
        return logging.getLogger(f"task.{self.dag_id}.{self.task_name}")


@dataclass
class Task:
    name: str
    func: Callable[[Context], Any]
    upstream: list[str] = field(default_factory=list)
    retries: int = 0
    retry_delay: float = 0.0           # secondes
    backoff: bool = False              # True : le délai double à chaque nouvelle tentative
    timeout: float | None = None       # secondes
    trigger_rule: str = "all_success"
    branch: bool = False               # True : la tâche renvoie le nom (ou la liste) des suites à exécuter


class DAG:
    def __init__(
        self,
        dag_id: str,
        schedule: str | None = None,   # "@daily", "@hourly", "@minutely", "every:N" (secondes) ou None
        start_date: str | None = None, # AAAA-MM-JJ : première date logique pour "every:N"
        emits: list[str] | None = None,
        subscribes: list[str] | None = None,
        params: dict | None = None,
        on_failure: Callable[[dict], None] | None = None,
    ):
        self.dag_id = dag_id
        self.schedule = schedule
        self.start_date = start_date
        self.emits = list(emits or [])
        self.subscribes = list(subscribes or [])
        self.params = dict(params or {})
        self.on_failure = on_failure
        self.tasks: dict[str, Task] = {}

    # -- déclaration ---------------------------------------------------------
    def task(
        self,
        after: list | None = None,
        retries: int = 0,
        retry_delay: float = 0.0,
        backoff: bool = False,
        timeout: float | None = None,
        trigger_rule: str = "all_success",
        branch: bool = False,
        name: str | None = None,
    ):
        """Décorateur : transforme une fonction en tâche du DAG et renvoie l'objet Task."""
        if trigger_rule not in TRIGGER_RULES:
            raise ValueError(f"trigger_rule inconnue : {trigger_rule} (choix : {TRIGGER_RULES})")

        def decorateur(func):
            nom = name or func.__name__
            if nom in self.tasks:
                raise ValueError(f"Tâche déjà définie : {nom}")
            amont = [a.name if isinstance(a, Task) else str(a) for a in (after or [])]
            t = Task(nom, func, amont, retries, retry_delay, backoff, timeout, trigger_rule, branch)
            self.tasks[nom] = t
            return t

        return decorateur

    # -- vérification --------------------------------------------------------
    def validate(self) -> None:
        for t in self.tasks.values():
            for u in t.upstream:
                if u not in self.tasks:
                    raise ValueError(f"[{self.dag_id}] '{t.name}' dépend de '{u}' qui n'existe pas")
        self.order()  # lève ValueError si cycle

    def order(self) -> list[str]:
        """Ordre d'exécution valide (tri topologique)."""
        graphe = {n: set(t.upstream) for n, t in self.tasks.items()}
        try:
            return list(TopologicalSorter(graphe).static_order())
        except CycleError as exc:
            raise ValueError(f"[{self.dag_id}] cycle dans les dépendances : {exc.args[1]}") from exc

    def downstream(self, name: str) -> list[str]:
        return [n for n, t in self.tasks.items() if name in t.upstream]
