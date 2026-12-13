"""
state.py : mémoire du moteur (qui a tourné, quand, avec quel résultat).

C'est ce qui permet la reprise après panne et le backfill idempotent.
Deux tables : dag_runs (un run = une exécution d'un DAG pour une date)
et task_instances (l'état de chaque tâche d'un run).

SQLite (fichier, rien à installer) par défaut ; PostgreSQL en option (schéma audit).
"""
from __future__ import annotations

import json
import sqlite3
import threading
from datetime import datetime


def _now() -> str:
    return datetime.now().isoformat(timespec="seconds")


class SqlStore:
    def __init__(self, conn, placeholder: str = "?", prefix: str = ""):
        self.conn = conn
        self.ph = placeholder
        self.p = prefix
        self.lock = threading.RLock()
        self._creer_tables()

    # -- fabriques -----------------------------------------------------------
    @classmethod
    def sqlite(cls, chemin: str = ":memory:") -> "SqlStore":
        conn = sqlite3.connect(chemin, check_same_thread=False, timeout=30)
        return cls(conn, "?", "")

    @classmethod
    def postgres(cls, dsn: str) -> "SqlStore":
        import psycopg2
        conn = psycopg2.connect(dsn)
        with conn, conn.cursor() as cur:
            cur.execute("CREATE SCHEMA IF NOT EXISTS audit")
        return cls(conn, "%s", "audit.")

    # -- outils internes -----------------------------------------------------
    def _exec(self, sql: str, args: tuple = (), fetch: str | None = None):
        sql = sql.replace("?", self.ph)
        with self.lock:
            cur = self.conn.cursor()
            try:
                cur.execute(sql, args)
                res = cur.fetchall() if fetch == "all" else cur.fetchone() if fetch == "one" else None
                self.conn.commit()
                return res
            except Exception:
                self.conn.rollback()
                raise
            finally:
                cur.close()

    def _creer_tables(self) -> None:
        self._exec(f"""CREATE TABLE IF NOT EXISTS {self.p}dag_runs (
            run_id TEXT PRIMARY KEY, dag_id TEXT NOT NULL, run_date TEXT NOT NULL,
            state TEXT NOT NULL, params TEXT, started_at TEXT, ended_at TEXT)""")
        self._exec(f"""CREATE TABLE IF NOT EXISTS {self.p}task_instances (
            run_id TEXT NOT NULL, task_id TEXT NOT NULL, state TEXT NOT NULL,
            try_number INTEGER DEFAULT 0, result TEXT, error TEXT,
            started_at TEXT, ended_at TEXT, PRIMARY KEY (run_id, task_id))""")

    # -- runs ----------------------------------------------------------------
    def create_run(self, dag_id: str, run_date: str, params: dict) -> str:
        run_id = f"{dag_id}__{run_date}__{datetime.now():%Y%m%dT%H%M%S%f}"
        self._exec(
            f"INSERT INTO {self.p}dag_runs (run_id, dag_id, run_date, state, params, started_at) "
            "VALUES (?, ?, ?, 'running', ?, ?)",
            (run_id, dag_id, run_date, json.dumps(params), _now()),
        )
        return run_id

    def get_run(self, run_id: str) -> dict | None:
        row = self._exec(
            f"SELECT run_id, dag_id, run_date, state, params, started_at, ended_at "
            f"FROM {self.p}dag_runs WHERE run_id = ?", (run_id,), "one")
        if not row:
            return None
        cles = ("run_id", "dag_id", "run_date", "state", "params", "started_at", "ended_at")
        d = dict(zip(cles, row))
        d["params"] = json.loads(d["params"] or "{}")
        return d

    def update_run(self, run_id: str, state: str) -> None:
        fin = _now() if state in ("success", "failed") else None
        self._exec(f"UPDATE {self.p}dag_runs SET state = ?, ended_at = ? WHERE run_id = ?",
                   (state, fin, run_id))

    def list_runs(self, dag_id: str | None = None, limit: int = 20) -> list[dict]:
        sql = f"SELECT run_id, dag_id, run_date, state, started_at, ended_at FROM {self.p}dag_runs"
        args: tuple = ()
        if dag_id:
            sql += " WHERE dag_id = ?"
            args = (dag_id,)
        sql += " ORDER BY started_at DESC, run_id DESC LIMIT " + str(int(limit))
        cles = ("run_id", "dag_id", "run_date", "state", "started_at", "ended_at")
        return [dict(zip(cles, r)) for r in self._exec(sql, args, "all")]

    def last_run_date(self, dag_id: str) -> str | None:
        row = self._exec(f"SELECT MAX(run_date) FROM {self.p}dag_runs WHERE dag_id = ?", (dag_id,), "one")
        return row[0] if row and row[0] else None

    def has_success(self, dag_id: str, run_date: str) -> bool:
        row = self._exec(
            f"SELECT COUNT(*) FROM {self.p}dag_runs WHERE dag_id = ? AND run_date = ? AND state = 'success'",
            (dag_id, run_date), "one")
        return bool(row and row[0])

    # -- tâches --------------------------------------------------------------
    def set_task(self, run_id: str, task_id: str, state: str, try_number: int | None = None,
                 result=None, error: str | None = None, started: bool = False, ended: bool = False) -> None:
        with self.lock:
            ancien = self._exec(
                f"SELECT try_number, result, error, started_at, ended_at FROM {self.p}task_instances "
                "WHERE run_id = ? AND task_id = ?", (run_id, task_id), "one")
            tn, res, err, deb, fin = ancien if ancien else (0, None, None, None, None)
            if try_number is not None:
                tn = try_number
            if result is not None:
                res = json.dumps(result)
            if state == "running":
                err = None
            if error is not None:
                err = error
            if started:
                deb, fin = _now(), None
            if ended:
                fin = _now()
            self._exec(f"DELETE FROM {self.p}task_instances WHERE run_id = ? AND task_id = ?", (run_id, task_id))
            self._exec(
                f"INSERT INTO {self.p}task_instances "
                "(run_id, task_id, state, try_number, result, error, started_at, ended_at) "
                "VALUES (?, ?, ?, ?, ?, ?, ?, ?)",
                (run_id, task_id, state, tn, res, err, deb, fin))

    def task_states(self, run_id: str) -> dict[str, dict]:
        rows = self._exec(
            f"SELECT task_id, state, try_number, result, error, started_at, ended_at "
            f"FROM {self.p}task_instances WHERE run_id = ?", (run_id,), "all")
        out = {}
        for t, s, n, r, e, d, f in rows:
            out[t] = {"state": s, "try_number": n, "result": json.loads(r) if r is not None else None,
                      "error": e, "started_at": d, "ended_at": f}
        return out
