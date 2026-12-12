"""
DAG de démonstration : montre chaque fonctionnalité du moteur sur un petit scénario.

  python -m orchestrator run demo_pipeline --date 2009-12-01
  python -m orchestrator run demo_pipeline --date 2009-12-02 --param simuler_timeout=oui
  DEMO_PANNE=1 python -m orchestrator run demo_pipeline --date 2009-12-03   (panne)
  python -m orchestrator resume <run_id>                                    (reprise)
"""
import os
import time

from orchestrator import DAG, NonRetryableError

dag = DAG("demo_pipeline", schedule="every:5", start_date="2009-12-01", emits=["demo_termine"])


@dag.task(retries=3, retry_delay=0.5, backoff=True)
def appel_api(ctx):
    """Simule une API instable : échoue 2 fois, réussit à la 3e tentative (retry + backoff)."""
    ctx.log.info("appel API, tentative %d", ctx.try_number)
    if ctx.try_number < 3:
        raise ConnectionError("API indisponible")
    return {"EUR": 1.12, "USD": 1.27}


@dag.task(branch=True)
def verifier_fichier(ctx):
    """Branche : on saute la transformation les jours sans vente (dimanche simulé = jour 7, 14...)."""
    jour = int(ctx.run_date[-2:])
    return "pas_de_vente" if jour % 7 == 0 else "charger_ventes"


@dag.task(after=[verifier_fichier], timeout=2)
def charger_ventes(ctx):
    ctx.log.info("chargement des ventes du %s", ctx.run_date)
    if ctx.params.get("simuler_timeout"):
        time.sleep(10)  # dépasse timeout=2 : le moteur tue la tâche
    return 1500


@dag.task(after=[verifier_fichier])
def pas_de_vente(ctx):
    ctx.log.info("aucun fichier ce jour-là")


@dag.task(after=[charger_ventes, appel_api])
def transformer(ctx):
    """Contrat : on refuse un nombre de lignes incohérent (erreur définitive, pas de retry)."""
    nb = ctx.xcom("charger_ventes")
    if nb <= 0:
        raise NonRetryableError("contrat violé : 0 ligne")
    if os.environ.get("DEMO_PANNE"):
        raise RuntimeError("panne simulée pendant la transformation")
    return {"lignes": nb, "taux": ctx.xcom("appel_api")}


@dag.task(after=[transformer, pas_de_vente], trigger_rule="none_failed")
def terminer(ctx):
    ctx.log.info("pipeline terminé pour %s", ctx.run_date)
    return "ok"
