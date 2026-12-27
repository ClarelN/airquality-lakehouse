"""Contrôles qualité des données (mini-framework « expectations », sans dépendance).

Chaque contrôle renvoie un résultat normalisé, historisé dans ``aq_ops.dq_results``
(et visible dans Power BI). Un contrôle de sévérité ``error`` en échec arrête le pipeline ;
``warn`` est seulement signalé.
"""

from __future__ import annotations

import datetime as dt
from dataclasses import asdict, dataclass

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from .config import PHYSICAL_BOUNDS


@dataclass
class CheckResult:
    run_id: str
    checked_at: dt.datetime
    table_name: str
    check_name: str
    severity: str  # "error" | "warn"
    passed: bool
    observed: float | None
    threshold: float | None
    details: str


class DataQualityError(Exception):
    pass


class Checker:
    def __init__(self, run_id: str):
        self.run_id = run_id
        self.results: list[CheckResult] = []

    def _add(self, table, name, severity, passed, observed=None, threshold=None, details=""):
        self.results.append(
            CheckResult(
                self.run_id,
                dt.datetime.now(dt.timezone.utc).replace(tzinfo=None),
                table,
                name,
                severity,
                bool(passed),
                None if observed is None else float(observed),
                None if threshold is None else float(threshold),
                details,
            )
        )

    # ── contrôles génériques ────────────────────────────────────────────────
    def not_empty(self, df: DataFrame, table: str, severity: str = "error"):
        n = df.count()
        self._add(table, "not_empty", severity, n > 0, n, 1, f"{n} lignes")
        return n

    def no_nulls(self, df: DataFrame, table: str, cols: list[str], severity: str = "error"):
        row = df.select([F.sum(F.col(c).isNull().cast("int")).alias(c) for c in cols]).first()
        for c in cols:
            n = row[c] or 0
            self._add(table, f"no_nulls:{c}", severity, n == 0, n, 0, f"{n} valeurs nulles")

    def unique(self, df: DataFrame, table: str, keys: list[str], severity: str = "error"):
        dup = df.groupBy(*keys).count().where("count > 1").count()
        self._add(table, f"unique:{'+'.join(keys)}", severity, dup == 0, dup, 0, f"{dup} clés dupliquées")

    def max_ratio(self, df: DataFrame, table: str, condition: str, max_ratio: float, name: str, severity: str = "warn"):
        total = df.count()
        bad = df.where(condition).count()
        ratio = bad / total if total else 0.0
        self._add(
            table, name, severity, ratio <= max_ratio, round(ratio, 4), max_ratio, f"{bad}/{total} lignes ({ratio:.2%})"
        )

    def ratio(self, table: str, bad: int, total: int, max_ratio: float, name: str, severity: str = "warn"):
        r = bad / total if total else 0.0
        self._add(table, name, severity, r <= max_ratio, round(r, 4), max_ratio, f"{bad}/{total} ({r:.2%})")

    def values_within_bounds(self, df: DataFrame, table: str, severity: str = "error"):
        """Les mesures marquées « ok » doivent toutes respecter les bornes physiques."""
        cond = None
        for p, (lo, hi) in PHYSICAL_BOUNDS.items():
            c = (F.col("parameter") == p) & ((F.col("value") < lo) | (F.col("value") > hi))
            cond = c if cond is None else (cond | c)
        n = df.where((F.col("quality_flag") == "ok") & cond).count()
        self._add(table, "ok_values_within_physical_bounds", severity, n == 0, n, 0, f"{n} valeurs incohérentes")

    def referential_integrity(self, fact: DataFrame, dim: DataFrame, key: str, table: str, severity: str = "error"):
        orphans = fact.select(key).distinct().join(dim.select(key), key, "left_anti").count()
        self._add(table, f"fk:{key}", severity, orphans == 0, orphans, 0, f"{orphans} clés orphelines")

    def freshness(self, df: DataFrame, table: str, ts_col: str, max_age_days: int, severity: str = "warn"):
        last = df.agg(F.max(ts_col)).first()[0]
        if last is None:
            self._add(table, "freshness", severity, False, None, max_age_days, "aucune donnée")
            return
        if isinstance(last, dt.date) and not isinstance(last, dt.datetime):
            last = dt.datetime.combine(last, dt.time())
        age = (dt.datetime.now(dt.timezone.utc).replace(tzinfo=None) - last).days
        self._add(
            table,
            "freshness",
            severity,
            age <= max_age_days,
            age,
            max_age_days,
            f"dernière donnée : {last:%Y-%m-%d %H:%M} ({age} j)",
        )

    def expression(self, df: DataFrame, table: str, failing_condition: str, name: str, severity: str = "error"):
        n = df.where(failing_condition).count()
        self._add(table, name, severity, n == 0, n, 0, f"{n} lignes vérifient « {failing_condition} »")

    # ── restitution ─────────────────────────────────────────────────────────
    def to_df(self, spark: SparkSession) -> DataFrame:
        schema = (
            "run_id string, checked_at timestamp, table_name string, check_name string, severity string, "
            "passed boolean, observed double, threshold double, details string"
        )
        return spark.createDataFrame([tuple(asdict(r).values()) for r in self.results], schema)

    def summary(self) -> str:
        lines = []
        for r in self.results:
            icon = "OK  " if r.passed else ("FAIL" if r.severity == "error" else "WARN")
            lines.append(f"[{icon}] {r.table_name:<40} {r.check_name:<45} {r.details}")
        return "\n".join(lines)

    def raise_on_error(self):
        failed = [r for r in self.results if not r.passed and r.severity == "error"]
        if failed:
            msg = "; ".join(f"{r.table_name}.{r.check_name} ({r.details})" for r in failed)
            raise DataQualityError(f"{len(failed)} contrôle(s) bloquant(s) en échec : {msg}")
