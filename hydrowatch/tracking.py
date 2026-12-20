"""Suivi d'experiences MLflow tolerant aux pannes : si le serveur est indisponible, l'entrainement continue."""
from __future__ import annotations

import os
from contextlib import contextmanager

os.environ.setdefault("MLFLOW_HTTP_REQUEST_MAX_RETRIES", "2")
os.environ.setdefault("MLFLOW_HTTP_REQUEST_TIMEOUT", "15")
os.environ.setdefault("GIT_PYTHON_REFRESH", "quiet")  # pas de git dans l'image : evite un avertissement

from . import config  # noqa: E402


class Run:
    """Facade minimale : toutes les methodes sont sans effet si MLflow est indisponible."""

    def __init__(self, mlflow=None):
        self.m = mlflow

    def _safe(self, fn, *a, **k):
        if self.m is None:
            return None
        try:
            return fn(*a, **k)
        except Exception as exc:  # pragma: no cover - depend du serveur
            print(f"[mlflow] ignore : {type(exc).__name__}: {str(exc)[:120]}")
            return None

    def params(self, d: dict) -> None:
        self._safe(lambda: self.m.log_params({k: str(v)[:250] for k, v in d.items()}))

    def metrics(self, d: dict, step: int | None = None) -> None:
        clean = {k: float(v) for k, v in d.items() if v is not None and v == v}
        self._safe(lambda: self.m.log_metrics(clean, step=step))

    def tags(self, d: dict) -> None:
        self._safe(lambda: self.m.set_tags(d))

    def artifact(self, path: str) -> None:
        self._safe(lambda: self.m.log_artifact(path))

    def spark_model(self, model, name: str = "model") -> None:
        def _log():
            import mlflow.spark

            mlflow.spark.log_model(model, name)

        self._safe(_log)


@contextmanager
def tracked_run(experiment: str, run_name: str, nested: bool = False):
    try:
        import mlflow

        mlflow.set_tracking_uri(config.MLFLOW_URI)
        mlflow.set_experiment(experiment)
        mlflow.start_run(run_name=run_name, nested=nested)
    except Exception as exc:
        print(f"[mlflow] indisponible ({type(exc).__name__}) - entrainement sans suivi")
        yield Run(None)
        return
    try:
        yield Run(mlflow)
    finally:
        try:
            mlflow.end_run()
        except Exception:
            pass
