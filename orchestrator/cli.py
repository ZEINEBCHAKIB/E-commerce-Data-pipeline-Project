"""
Ligne de commande :  python -m orchestrator <commande>

  list                                   liste les DAGs trouvés dans dags/
  run <dag> --date AAAA-MM-JJ            lance un run
  resume <run_id>                        reprend un run en échec (sans refaire les tâches réussies)
  backfill <dag> --start D --end F       rejoue une plage de dates (--force pour tout refaire)
  scheduler [--duration N]               démarre la planification en arrière-plan
  status [--dag X] [--run-id Y]          affiche l'état des runs / des tâches

État stocké dans SQLite (orchestrator_state.db) ; avec --state postgres, dans le schéma audit
du PostgreSQL pointé par WAREHOUSE_DSN.
"""
from __future__ import annotations

import argparse
import importlib.util
import logging
import os
import sys
import time
from pathlib import Path

from orchestrator.core import DAG
from orchestrator.engine import Orchestrator
from orchestrator.scheduler import Scheduler
from orchestrator.state import SqlStore


def charger_dags(dossier: Path) -> list[DAG]:
    dags: list[DAG] = []
    for fichier in sorted(dossier.glob("*.py")):
        if fichier.name.startswith("_"):
            continue
        try:
            spec = importlib.util.spec_from_file_location(f"dag_{fichier.stem}", fichier)
            module = importlib.util.module_from_spec(spec)
            spec.loader.exec_module(module)
        except Exception as exc:  # noqa: BLE001
            print(f"[attention] {fichier.name} ignoré : {type(exc).__name__}: {exc}", file=sys.stderr)
            continue
        for valeur in vars(module).values():
            if isinstance(valeur, DAG) and valeur not in dags:
                dags.append(valeur)
    return dags


def _store(choix: str) -> SqlStore:
    if choix == "postgres":
        return SqlStore.postgres(os.environ.get("WAREHOUSE_DSN", "postgresql://retail:retail@localhost:5432/retail_dw"))
    return SqlStore.sqlite(os.environ.get("ORCH_DB", "orchestrator_state.db"))


def _afficher(lignes: list[list], entetes: list[str]) -> None:
    largeurs = [max(len(str(x)) for x in col) for col in zip(entetes, *lignes)] if lignes else [len(e) for e in entetes]
    fmt = "  ".join(f"{{:<{w}}}" for w in largeurs)
    print(fmt.format(*entetes))
    print(fmt.format(*["-" * w for w in largeurs]))
    for l in lignes:
        print(fmt.format(*[str(x) if x is not None else "" for x in l]))


def main(argv: list[str] | None = None) -> int:
    p = argparse.ArgumentParser(prog="orchestrator")
    p.add_argument("--dags-dir", default="dags")
    p.add_argument("--state", choices=["sqlite", "postgres"], default="sqlite")
    p.add_argument("--logs-dir", default="logs")
    p.add_argument("--workers", type=int, default=1, help="tâches exécutées en parallèle")
    sub = p.add_subparsers(dest="cmd", required=True)
    sub.add_parser("list")
    r = sub.add_parser("run"); r.add_argument("dag"); r.add_argument("--date"); r.add_argument("--param", action="append", default=[])
    rs = sub.add_parser("resume"); rs.add_argument("run_id")
    b = sub.add_parser("backfill"); b.add_argument("dag"); b.add_argument("--start", required=True); b.add_argument("--end", required=True); b.add_argument("--force", action="store_true")
    s = sub.add_parser("scheduler"); s.add_argument("--duration", type=float, default=0, help="0 = jusqu'à Ctrl+C")
    st = sub.add_parser("status"); st.add_argument("--dag"); st.add_argument("--run-id")
    a = p.parse_args(argv)

    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    racine = Path.cwd()
    for chemin in (racine / "src", racine):  # permet aux DAGs d'importer src/ingestion, etc.
        if str(chemin) not in sys.path:
            sys.path.insert(0, str(chemin))

    dags = charger_dags(Path(a.dags_dir))
    store = _store(a.state)
    orch = Orchestrator(dags, store, a.logs_dir, a.workers)

    if a.cmd == "list":
        _afficher([[d.dag_id, d.schedule or "-", len(d.tasks), ",".join(d.emits) or "-", ",".join(d.subscribes) or "-"]
                   for d in dags], ["dag", "planning", "tâches", "émet", "écoute"])
    elif a.cmd == "run":
        params = dict(x.split("=", 1) for x in a.param)
        from datetime import date
        res = orch.trigger(a.dag, a.date or date.today().isoformat(), params)
        print(f"\nRun {res['run_id']} : {res['state']}")
        return 0 if res["state"] == "success" else 1
    elif a.cmd == "resume":
        res = orch.resume(a.run_id)
        print(f"\nRun {res['run_id']} : {res['state']}")
        return 0 if res["state"] == "success" else 1
    elif a.cmd == "backfill":
        res = orch.backfill(a.dag, a.start, a.end, a.force)
        print(f"\nBackfill : {len(res['executes'])} exécuté(s), {len(res['sautes'])} sauté(s), {len(res['echecs'])} en échec")
        return 0 if not res["echecs"] else 1
    elif a.cmd == "scheduler":
        sch = Scheduler(orch)
        sch.start()
        print("Scheduler démarré (Ctrl+C pour arrêter)")
        try:
            if a.duration:
                time.sleep(a.duration)
            else:
                while True:
                    time.sleep(1)
        except KeyboardInterrupt:
            pass
        sch.stop()
    elif a.cmd == "status":
        if a.run_id:
            run = store.get_run(a.run_id)
            if not run:
                print("Run inconnu"); return 1
            print(f"Run {run['run_id']} : {run['state']} (date logique {run['run_date']})\n")
            _afficher([[t, i["state"], i["try_number"], (i["error"] or "")[:60]] for t, i in store.task_states(a.run_id).items()],
                      ["tâche", "état", "tentatives", "erreur"])
        else:
            _afficher([[x["run_id"], x["run_date"], x["state"], x["started_at"]] for x in store.list_runs(a.dag)],
                      ["run_id", "date", "état", "début"])
    return 0


if __name__ == "__main__":
    sys.exit(main())
