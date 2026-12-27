"""Configuration centrale du lakehouse : noms de tables, chemins, référentiels métier.

Tout ce qui est « connaissance métier » (seuils OMS, barèmes AQI, bornes physiques,
conversions d'unités) est centralisé ici pour être versionné, testé et réutilisé
par toutes les couches.
"""

from __future__ import annotations

import os
from dataclasses import dataclass, field

# ──────────────────────────────────────────────────────────────────────────────
# Environnement : Unity Catalog (Databricks) ou metastore local (tests / CI)
# ──────────────────────────────────────────────────────────────────────────────


@dataclass(frozen=True)
class LakehouseConfig:
    """Paramètres d'exécution. Sur Databricks Free Edition, le catalogue par défaut
    s'appelle ``workspace``. En local, ``catalog`` vaut ``None`` (noms à 2 niveaux)."""

    catalog: str | None = "workspace"
    bronze_schema: str = "aq_bronze"
    silver_schema: str = "aq_silver"
    gold_schema: str = "aq_gold"
    ops_schema: str = "aq_ops"
    # Zone d'atterrissage des fichiers bruts (Volume Unity Catalog sur Databricks)
    landing_root: str = "/Volumes/workspace/aq_bronze/landing"
    # Checkpoints / schémas Auto Loader
    checkpoint_root: str = "/Volumes/workspace/aq_bronze/checkpoints"
    # Exports CSV pour Power BI
    export_root: str = "/Volumes/workspace/aq_gold/exports"
    conf_dir: str = field(default_factory=lambda: _default_conf_dir())

    def table(self, layer: str, name: str) -> str:
        schema = {
            "bronze": self.bronze_schema,
            "silver": self.silver_schema,
            "gold": self.gold_schema,
            "ops": self.ops_schema,
        }[layer]
        return f"{self.catalog}.{schema}.{name}" if self.catalog else f"{schema}.{name}"

    def schema(self, layer: str) -> str:
        return self.table(layer, "x").rsplit(".", 1)[0]

    @property
    def landing_douala(self) -> str:
        return f"{self.landing_root}/douala"

    @property
    def landing_openaq(self) -> str:
        return f"{self.landing_root}/openaq"

    @property
    def landing_weather(self) -> str:
        return f"{self.landing_root}/weather"


def _default_conf_dir() -> str:
    here = os.path.dirname(os.path.abspath(__file__))
    return os.path.abspath(os.path.join(here, "..", "..", "conf"))


def local_config(base_dir: str) -> LakehouseConfig:
    """Configuration pour l'exécution locale (tests, CI, démo sur PC)."""
    return LakehouseConfig(
        catalog=None,
        landing_root=os.path.join(base_dir, "landing"),
        checkpoint_root=os.path.join(base_dir, "checkpoints"),
        export_root=os.path.join(base_dir, "exports"),
    )


# ──────────────────────────────────────────────────────────────────────────────
# Référentiel des polluants
# ──────────────────────────────────────────────────────────────────────────────

# Unité canonique après normalisation (silver)
CANONICAL_UNITS: dict[str, str] = {
    "pm25": "µg/m³",
    "pm10": "µg/m³",
    "pm1": "µg/m³",
    "no2": "µg/m³",
    "o3": "µg/m³",
    "so2": "µg/m³",
    "co": "mg/m³",
    "hcho": "mg/m³",
    "tvoc": "mg/m³",
    "temperature": "°C",
    "humidity": "%",
    "particles": "particules/L",
    "aqi_device": "indice",
}

PARAMETER_LABELS_FR: dict[str, str] = {
    "pm25": "Particules fines PM2.5",
    "pm10": "Particules PM10",
    "pm1": "Particules PM1",
    "no2": "Dioxyde d'azote NO₂",
    "o3": "Ozone O₃",
    "so2": "Dioxyde de soufre SO₂",
    "co": "Monoxyde de carbone CO",
    "hcho": "Formaldéhyde HCHO",
    "tvoc": "COV totaux (TVOC)",
    "temperature": "Température",
    "humidity": "Humidité relative",
    "particles": "Comptage de particules",
    "aqi_device": "AQI affiché par le capteur",
}

# Alias OpenAQ → nom canonique
OPENAQ_PARAMETER_ALIASES: dict[str, str] = {
    "pm25": "pm25",
    "pm2.5": "pm25",
    "pm10": "pm10",
    "pm1": "pm1",
    "no2": "no2",
    "o3": "o3",
    "so2": "so2",
    "co": "co",
    "temperature": "temperature",
    "relativehumidity": "humidity",
}

# Masses molaires (g/mol) pour convertir ppm/ppb → µg/m³ à 25 °C, 1 atm
MOLAR_MASS: dict[str, float] = {"no2": 46.0055, "o3": 47.9982, "so2": 64.066, "co": 28.010}
MOLAR_VOLUME_25C = 24.45  # L/mol

# Bornes physiques plausibles (unité canonique). Hors bornes → quality_flag = 'out_of_range'
PHYSICAL_BOUNDS: dict[str, tuple[float, float]] = {
    "pm25": (0.0, 1000.0),
    "pm10": (0.0, 2000.0),
    "pm1": (0.0, 1000.0),
    "no2": (0.0, 2000.0),
    "o3": (0.0, 1000.0),
    "so2": (0.0, 2000.0),
    "co": (0.0, 100.0),
    "hcho": (0.0, 5.0),
    "tvoc": (0.0, 50.0),
    "temperature": (-20.0, 60.0),
    "humidity": (0.0, 100.0),
    "particles": (0.0, 1_000_000.0),
    "aqi_device": (0.0, 500.0),
}

# Lignes directrices OMS 2021 (Global Air Quality Guidelines), unité canonique
# https://www.who.int/publications/i/item/9789240034228
WHO_2021_GUIDELINES: dict[str, dict[str, float | None]] = {
    "pm25": {"24h": 15.0, "annual": 5.0},
    "pm10": {"24h": 45.0, "annual": 15.0},
    "no2": {"24h": 25.0, "annual": 10.0},
    "so2": {"24h": 40.0, "annual": None},
    "co": {"24h": 4.0, "annual": None},
    "o3": {"24h": None, "annual": None, "8h": 100.0},
}

# Barèmes AQI US EPA (révision PM2.5 de février 2024)
# (C_low, C_high, I_low, I_high)
AQI_BREAKPOINTS: dict[str, list[tuple[float, float, int, int]]] = {
    "pm25": [
        (0.0, 9.0, 0, 50),
        (9.1, 35.4, 51, 100),
        (35.5, 55.4, 101, 150),
        (55.5, 125.4, 151, 200),
        (125.5, 225.4, 201, 300),
        (225.5, 325.4, 301, 500),
    ],
    "pm10": [
        (0, 54, 0, 50),
        (55, 154, 51, 100),
        (155, 254, 101, 150),
        (255, 354, 151, 200),
        (355, 424, 201, 300),
        (425, 604, 301, 500),
    ],
}

AQI_CATEGORIES_FR: list[tuple[int, int, str]] = [
    (0, 50, "Bon"),
    (51, 100, "Modéré"),
    (101, 150, "Mauvais pour les personnes sensibles"),
    (151, 200, "Mauvais"),
    (201, 300, "Très mauvais"),
    (301, 500, "Dangereux"),
]

# Règles de complétude (bonne pratique OMS / EPA : ≥ 75 % des données)
MIN_HOURLY_COMPLETENESS = 0.75  # une heure valide = ≥ 75 % des pas attendus
MIN_VALID_HOURS_PER_DAY = 18  # une journée valide = ≥ 18 h valides sur 24

# Pas d'échantillonnage attendu par source (secondes)
EXPECTED_INTERVAL_SECONDS: dict[str, int] = {"douala_sensor": 60, "openaq": 3600}

# Un trou de mesure = écart > N × pas attendu
GAP_FACTOR = 3

SETTING_LABELS_FR = {
    "indoor": "Intérieur",
    "outdoor": "Extérieur",
    "transition": "Transition (exclu)",
    "unknown": "Non renseigné",
}
