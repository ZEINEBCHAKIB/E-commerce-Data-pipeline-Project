"""
Tests du mini-orchestrateur. Aucune base à installer : l'état est stocké dans SQLite en mémoire.
Les tâches tournent dans des sous-processus : pour compter leurs appels, on écrit dans des fichiers.

Lancer :  pytest tests/test_orchestrator.py -v
"""
import time
from pathlib import Path

import pytest

from orchestrator import DAG, NonRetryableError, Orchestrator, Scheduler, SqlStore, run_dag


@pytest.fixture
def store():
    return SqlStore.sqlite(":memory:")


@pytest.fixture
def logs(tmp_path):
    return tmp_path / "logs"


def compter(fichier: Path) -> int:
    return len(fichier.read_text().splitlines()) if fichier.exists() else 0


def noter(fichier: Path) -> None:
    with open(fichier, "a") as f:
        f.write("x\n")


# --- 1. Dépendances et échange de résultats ---------------------------------
def test_ordre_et_xcom(store, logs):
    dag = DAG("t_xcom")

    @dag.task()
    def a(ctx):
        return 20

    @dag.task(after=[a])
    def b(ctx):
        return ctx.xcom("a") + 1

    @dag.task(after=[b])
    def c(ctx):
        return ctx.xcom("b") * 2

    res = run_dag(dag, "2009-12-01", store, dossier_logs=logs)
    assert res["state"] == "success"
    assert store.task_states(res["run_id"])["c"]["result"] == 42


def test_cycle_refuse():
    dag = DAG("t_cycle")
    dag.task(after=["b"], name="a")(lambda ctx: 1)
    dag.task(after=["a"], name="b")(lambda ctx: 1)
    with pytest.raises(ValueError, match="cycle"):
        dag.validate()


def test_dependance_inconnue_refusee():
    dag = DAG("t_inconnue")
    dag.task(after=["fantome"], name="a")(lambda ctx: 1)
    with pytest.raises(ValueError, match="n'existe pas"):
        dag.validate()


# --- 2. Retry ---------------------------------------------------------------
def test_retry_puis_succes(store, logs, tmp_path):
    marque = tmp_path / "appels"
    dag = DAG("t_retry")

    @dag.task(retries=3, retry_delay=0.05)
    def instable(ctx):
        noter(marque)
        if ctx.try_number < 3:
            raise RuntimeError("panne temporaire")
        return "ok"

    res = run_dag(dag, "2009-12-01", store, dossier_logs=logs)
    info = store.task_states(res["run_id"])["instable"]
    assert res["state"] == "success"
    assert info["state"] == "success" and info["try_number"] == 3
    assert compter(marque) == 3


def test_retry_epuise_et_aval_bloque(store, logs):
    dag = DAG("t_epuise")

    @dag.task(retries=1, retry_delay=0.01)
    def casse(ctx):
        raise RuntimeError("toujours en panne")

    @dag.task(after=[casse])
    def suite(ctx):
        return 1

    res = run_dag(dag, "2009-12-01", store, dossier_logs=logs)
    etats = store.task_states(res["run_id"])
    assert res["state"] == "failed"
    assert etats["casse"]["state"] == "failed" and etats["casse"]["try_number"] == 2
    assert etats["suite"]["state"] == "upstream_failed"


def test_erreur_definitive_pas_de_retry(store, logs):
    dag = DAG("t_definitive")

    @dag.task(retries=5, retry_delay=0.01)
    def contrat_viole(ctx):
        raise NonRetryableError("contrat violé")

    res = run_dag(dag, "2009-12-01", store, dossier_logs=logs)
    info = store.task_states(res["run_id"])["contrat_viole"]
    assert info["state"] == "failed" and info["try_number"] == 1


def test_backoff_exponentiel(store, logs):
    dag = DAG("t_backoff")

    @dag.task(retries=2, retry_delay=0.2, backoff=True)
    def rate(ctx):
        raise RuntimeError("x")

    debut = time.time()
    run_dag(dag, "2009-12-01", store, dossier_logs=logs)
    assert time.time() - debut >= 0.55  # 0.2 + 0.4


# --- 3. Timeout -------------------------------------------------------------
def test_timeout_tue_la_tache(store, logs):
    dag = DAG("t_timeout")

    @dag.task(timeout=0.5)
    def lente(ctx):
        time.sleep(30)

    debut = time.time()
    res = run_dag(dag, "2009-12-01", store, dossier_logs=logs)
    info = store.task_states(res["run_id"])["lente"]
    assert time.time() - debut < 5
    assert info["state"] == "failed" and "Timeout" in info["error"]


def test_timeout_puis_retry_reussit(store, logs):
    dag = DAG("t_timeout_retry")

    @dag.task(timeout=0.5, retries=1, retry_delay=0.01)
    def parfois_lente(ctx):
        if ctx.try_number == 1:
            time.sleep(30)
        return "ok"

    res = run_dag(dag, "2009-12-01", store, dossier_logs=logs)
    assert res["state"] == "success"
    assert store.task_states(res["run_id"])["parfois_lente"]["try_number"] == 2


# --- 4. Branches et trigger rules -------------------------------------------
def _dag_branche(regle_fin: str):
    dag = DAG("t_branche")

    @dag.task(branch=True)
    def choisir(ctx):
        return "chemin_a"

    @dag.task(after=[choisir])
    def chemin_a(ctx):
        return "a"

    @dag.task(after=[choisir])
    def chemin_b(ctx):
        return "b"

    @dag.task(after=[chemin_a, chemin_b], trigger_rule=regle_fin)
    def fin(ctx):
        return "fin"

    return dag


def test_branche_et_none_failed(store, logs):
    res = run_dag(_dag_branche("none_failed"), "2009-12-01", store, dossier_logs=logs)
    assert res["tasks"] == {"choisir": "success", "chemin_a": "success", "chemin_b": "skipped", "fin": "success"}
    assert res["state"] == "success"


def test_branche_et_all_success_saute_la_fin(store, logs):
    res = run_dag(_dag_branche("all_success"), "2009-12-01", store, dossier_logs=logs)
    assert res["tasks"]["fin"] == "skipped"


def test_branche_valeur_invalide(store, logs):
    dag = DAG("t_branche_invalide")

    @dag.task(branch=True)
    def choisir(ctx):
        return "nimporte_quoi"

    @dag.task(after=[choisir])
    def suite(ctx):
        return 1

    res = run_dag(dag, "2009-12-01", store, dossier_logs=logs)
    assert res["tasks"]["choisir"] == "failed"


def test_all_done_s_execute_apres_un_echec(store, logs):
    dag = DAG("t_all_done")

    @dag.task()
    def casse(ctx):
        raise RuntimeError("x")

    @dag.task(after=[casse], trigger_rule="all_done")
    def nettoyage(ctx):
        return "propre"

    res = run_dag(dag, "2009-12-01", store, dossier_logs=logs)
    assert res["tasks"]["nettoyage"] == "success"
    assert res["state"] == "failed"  # le run reste en échec : une tâche a échoué


# --- 5. Contrat sur les résultats -------------------------------------------
def test_resultat_non_serialisable_refuse(store, logs):
    dag = DAG("t_json")

    @dag.task()
    def mauvais(ctx):
        return {1, 2, 3}  # un set n'est pas sérialisable en JSON

    res = run_dag(dag, "2009-12-01", store, dossier_logs=logs)
    assert res["tasks"]["mauvais"] == "failed"


# --- 6. Panne et reprise ----------------------------------------------------
def test_reprise_ne_refait_que_le_necessaire(store, logs, tmp_path):
    panne = tmp_path / "panne_active"
    panne.write_text("1")
    appels = {n: tmp_path / f"appels_{n}" for n in ("extraction", "transformation", "chargement")}
    dag = DAG("t_reprise")

    @dag.task()
    def extraction(ctx):
        noter(appels["extraction"])
        return 100

    @dag.task(after=[extraction])
    def transformation(ctx):
        noter(appels["transformation"])
        if panne.exists():
            raise RuntimeError("panne simulée")
        return ctx.xcom("extraction") + 1

    @dag.task(after=[transformation])
    def chargement(ctx):
        noter(appels["chargement"])
        return ctx.xcom("transformation")

    res1 = run_dag(dag, "2009-12-01", store, dossier_logs=logs)
    assert res1["state"] == "failed"
    assert res1["tasks"]["chargement"] == "upstream_failed"

    panne.unlink()  # on « répare » la panne
    res2 = run_dag(dag, "2009-12-01", store, resume_run_id=res1["run_id"], dossier_logs=logs)
    assert res2["run_id"] == res1["run_id"] and res2["state"] == "success"
    assert compter(appels["extraction"]) == 1      # PAS refaite
    assert compter(appels["transformation"]) == 2  # refaite
    assert compter(appels["chargement"]) == 1
    assert store.task_states(res2["run_id"])["chargement"]["result"] == 101


# --- 7. Parallélisme --------------------------------------------------------
def test_taches_independantes_en_parallele(store, logs):
    dag = DAG("t_parallele")
    for nom in ("p1", "p2", "p3"):
        dag.task(name=nom)(lambda ctx: time.sleep(0.6))
    debut = time.time()
    res = run_dag(dag, "2009-12-01", store, max_workers=3, dossier_logs=logs)
    assert res["state"] == "success"
    assert time.time() - debut < 1.5  # séquentiel : 1,8 s


# --- 8. Callback d'échec et journalisation ----------------------------------
def test_on_failure_et_fichier_de_log(store, logs):
    recus = []
    dag = DAG("t_callback", on_failure=recus.append)

    @dag.task()
    def casse(ctx):
        ctx.log.info("message de la tâche")
        raise RuntimeError("boum")

    res = run_dag(dag, "2009-12-01", store, dossier_logs=logs)
    assert len(recus) == 1 and recus[0]["task_id"] == "casse" and "boum" in recus[0]["error"]
    fichier = logs / "t_callback" / res["run_id"] / "casse" / "tentative_1.log"
    assert fichier.exists() and "message de la tâche" in fichier.read_text()


# --- 9. Événements entre DAGs (découplage) ----------------------------------
def test_evenement_declenche_le_dag_abonne(store, logs):
    ingestion = DAG("t_ingestion", emits=["donnees_brutes"])
    ingestion.task(name="charger")(lambda ctx: 1)
    transfo = DAG("t_transfo", subscribes=["donnees_brutes"])
    transfo.task(name="nettoyer")(lambda ctx: ctx.params["declenche_par"])

    orch = Orchestrator([ingestion, transfo], store, str(logs))
    orch.trigger("t_ingestion", "2009-12-03")
    runs = store.list_runs("t_transfo")
    assert len(runs) == 1 and runs[0]["run_date"] == "2009-12-03" and runs[0]["state"] == "success"


def test_pas_d_evenement_si_echec(store, logs):
    ingestion = DAG("t_ing2", emits=["evt"])
    ingestion.task(name="charger")(lambda ctx: 1 / 0)
    transfo = DAG("t_tr2", subscribes=["evt"])
    transfo.task(name="nettoyer")(lambda ctx: 1)
    Orchestrator([ingestion, transfo], store, str(logs)).trigger("t_ing2", "2009-12-03")
    assert store.list_runs("t_tr2") == []


# --- 10. Backfill idempotent ------------------------------------------------
def test_backfill_idempotent(store, logs, tmp_path):
    marque = tmp_path / "jours"
    dag = DAG("t_backfill")
    dag.task(name="traiter")(lambda ctx: noter(marque))
    orch = Orchestrator([dag], store, str(logs))

    r1 = orch.backfill("t_backfill", "2009-12-01", "2009-12-03")
    assert r1["executes"] == ["2009-12-01", "2009-12-02", "2009-12-03"] and compter(marque) == 3
    r2 = orch.backfill("t_backfill", "2009-12-01", "2009-12-05")  # 2 nouveaux jours seulement
    assert r2["sautes"] == ["2009-12-01", "2009-12-02", "2009-12-03"]
    assert r2["executes"] == ["2009-12-04", "2009-12-05"] and compter(marque) == 5
    orch.backfill("t_backfill", "2009-12-01", "2009-12-02", force=True)
    assert compter(marque) == 7


def test_backfill_plage_invalide(store, logs):
    dag = DAG("t_bf2")
    dag.task(name="x")(lambda ctx: 1)
    with pytest.raises(ValueError):
        Orchestrator([dag], store, str(logs)).backfill("t_bf2", "2009-12-05", "2009-12-01")


# --- 11. Planification en arrière-plan --------------------------------------
def test_scheduler_declenche_des_runs_automatiquement(store, logs):
    dag = DAG("t_planifie", schedule="every:1", start_date="2009-12-01")
    dag.task(name="traiter")(lambda ctx: ctx.run_date)
    sch = Scheduler(Orchestrator([dag], store, str(logs)), tick=0.1)
    sch.start()
    time.sleep(3.5)
    sch.stop()
    dates = sorted(r["run_date"] for r in store.list_runs("t_planifie"))
    assert len(dates) >= 2
    assert dates[:2] == ["2009-12-01", "2009-12-02"]  # une date logique de plus à chaque passage
    assert all(r["state"] == "success" for r in store.list_runs("t_planifie"))
