"""Script de collecte Green-Compute Site-Optimizer (Open-Meteo -> GCS -> BigQuery)."""

from __future__ import annotations

import argparse
import csv
import logging
import os
import random
import sys
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import requests
import yaml
from dotenv import load_dotenv

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
    datefmt="%Y-%m-%dT%H:%M:%SZ",
)
logger = logging.getLogger(__name__)

OPEN_METEO_FORECAST_URL = "https://api.open-meteo.com/v1/forecast"
HOURLY_VARIABLES = [
    "temperature_2m",
    "shortwave_radiation",
    "wind_speed_80m",  # Altitude la plus proche de 100m disponible dans la doc Open-Meteo
]

BASE_DIR = Path(__file__).resolve().parent
CONFIG_DIR = BASE_DIR / "config"
LOCAL_OUTPUT_DIR = BASE_DIR / "output"


def load_yaml(filename: str) -> dict[str, Any]:
    """Charge un fichier YAML depuis collect/config/."""
    path = CONFIG_DIR / filename
    if not path.exists():
        raise FileNotFoundError(f"Fichier de configuration introuvable : {path}")
    with path.open("r", encoding="utf-8") as handle:
        data = yaml.safe_load(handle)
    if not isinstance(data, dict):
        raise ValueError(f"Contenu YAML invalide dans {path}")
    return data


def select_active_tariff(
    tariffs: list[dict[str, Any]], site_id: str, run_date_str: str
) -> dict[str, Any]:
    """Retourne le tarif le plus recent dont valid_from <= date UTC du run."""
    eligible = [
        t
        for t in tariffs
        if t["site_id"] == site_id and str(t["valid_from"]) <= run_date_str
    ]
    if not eligible:
        raise ValueError(
            f"Aucun tarif actif trouve pour site_id={site_id} a la date {run_date_str}"
        )
    eligible.sort(key=lambda item: str(item["valid_from"]))
    return eligible[-1]


def fetch_open_meteo_forecast(latitude: float, longitude: float) -> dict[str, Any]:
    """Interroge l'API publique Open-Meteo (7 jours, horaire, UTC)."""
    params = {
        "latitude": latitude,
        "longitude": longitude,
        "hourly": ",".join(HOURLY_VARIABLES),
        "forecast_days": 7,
        "timezone": "UTC",
    }
    response = requests.get(OPEN_METEO_FORECAST_URL, params=params, timeout=30)
    response.raise_for_status()
    payload = response.json()
    if payload.get("error"):
        raise RuntimeError(f"Erreur Open-Meteo : {payload.get('reason')}")
    return payload


def build_site_rows(
    site: dict[str, Any],
    tariff: dict[str, Any],
    country_carbon: dict[str, Any],
    run_id: str,
    collected_at_iso: str,
    rng: random.Random,
) -> list[dict[str, Any]]:
    """Construit les 168 lignes horaires enrichies pour un site donne."""
    payload = fetch_open_meteo_forecast(site["latitude"], site["longitude"])
    hourly = payload["hourly"]

    times: list[str] = hourly["time"]
    temps: list[float | None] = hourly["temperature_2m"]
    solars: list[float | None] = hourly["shortwave_radiation"]
    winds: list[float | None] = hourly["wind_speed_80m"]

    if not (len(times) == len(temps) == len(solars) == len(winds)):
        raise ValueError(
            f"Longueurs de series horaires incoherentes pour {site['site_id']}"
        )

    # Disponibilite GPU simulee par run (documentee comme hypothese)
    gpu_capacity = int(site["gpu_capacity"])
    gpu_available = rng.randint(max(1, int(gpu_capacity * 0.2)), gpu_capacity)

    rows: list[dict[str, Any]] = []
    for idx, raw_time in enumerate(times):
        # Open-Meteo retourne 'YYYY-MM-DDTHH:MM' en UTC ; ajout de ':00Z' pour BigQuery TIMESTAMP
        forecast_time_utc = (
            f"{raw_time}:00Z" if len(raw_time) == 16 else f"{raw_time}Z"
        )
        rows.append(
            {
                "run_id": run_id,
                "collected_at": collected_at_iso,
                "site_id": site["site_id"],
                "city": site["city"],
                "country": site["country"],
                "latitude": site["latitude"],
                "longitude": site["longitude"],
                "forecast_time": forecast_time_utc,
                "temperature_c": temps[idx],
                "solar_wm2": solars[idx],
                "wind_kmh": winds[idx],
                "gpu_capacity": gpu_capacity,
                "gpu_available": gpu_available,
                "latency_paris_ms": site["latency_paris_ms"],
                "pue_nominal": site["pue_nominal"],
                "thermal_threshold_c": site["thermal_threshold_c"],
                "water_stress_index": site["water_stress_index"],
                "kwh_cost_eur": tariff["kwh_cost_eur"],
                "tariff_valid_from": str(tariff["valid_from"]),
                "carbon_intensity_a_g_per_kwh": country_carbon.get(
                    "scenario_a_g_per_kwh"
                ),
                "carbon_intensity_b_g_per_kwh": country_carbon[
                    "scenario_b_g_per_kwh"
                ],
                "carbon_source": country_carbon.get("source"),
                "carbon_year": country_carbon.get("year"),
            }
        )
    return rows


def write_csv(
    rows: list[dict[str, Any]], fieldnames: list[str], destination: Path
) -> None:
    """Ecrit les lignes collectees dans un fichier CSV UTF-8."""
    destination.parent.mkdir(parents=True, exist_ok=True)
    with destination.open("w", newline="", encoding="utf-8") as handle:
        writer = csv.DictWriter(handle, fieldnames=fieldnames)
        writer.writeheader()
        writer.writerows(rows)


def upload_to_gcs(
    local_path: Path, bucket_name: str, blob_path: str, project_id: str
) -> str:
    """Envoie le fichier CSV local vers Google Cloud Storage."""
    from google.cloud import storage

    client = storage.Client(project=project_id)
    bucket = client.bucket(bucket_name)
    blob = bucket.blob(blob_path)
    blob.upload_from_filename(str(local_path), content_type="text/csv")
    gcs_uri = f"gs://{bucket_name}/{blob_path}"
    logger.info("Fichier uploade vers GCS : %s", gcs_uri)
    return gcs_uri


def load_gcs_to_bigquery(
    gcs_uri: str,
    project_id: str,
    dataset_id: str,
    table_id: str,
    schema_config: list[dict[str, Any]],
) -> int:
    """Charge le CSV depuis GCS vers BigQuery en mode WRITE_TRUNCATE."""
    from google.cloud import bigquery

    client = bigquery.Client(project=project_id)
    table_ref = f"{project_id}.{dataset_id}.{table_id}"

    bq_schema = [
        bigquery.SchemaField(
            name=col["name"],
            field_type=col["type"],
            mode=col.get("mode", "NULLABLE"),
            description=col.get("description", ""),
        )
        for col in schema_config
    ]

    job_config = bigquery.LoadJobConfig(
        schema=bq_schema,
        source_format=bigquery.SourceFormat.CSV,
        skip_leading_rows=1,
        write_disposition=bigquery.WriteDisposition.WRITE_TRUNCATE,
        allow_jagged_rows=False,
    )

    load_job = client.load_table_from_uri(gcs_uri, table_ref, job_config=job_config)
    load_job.result()

    destination_table = client.get_table(table_ref)
    logger.info(
        "Chargement BigQuery termine (%s) : %d lignes dans la table.",
        table_ref,
        destination_table.num_rows,
    )
    return destination_table.num_rows


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Collecte des previsions horaires Open-Meteo pour Green-Compute."
    )
    parser.add_argument(
        "--dry-run",
        action="store_true",
        help="Execute la collecte en local uniquement sans appel GCS ni BigQuery.",
    )
    parser.add_argument(
        "--site-id",
        type=str,
        default=None,
        help="Filtre sur un seul site_id (ex: par-01). Par defaut : tous les sites.",
    )
    return parser.parse_args()


def main() -> int:
    load_dotenv(BASE_DIR / ".env")
    args = parse_args()

    sites_cfg = load_yaml("sites.yaml")["sites"]
    tariffs_cfg = load_yaml("tariffs.yaml")["tariffs"]
    carbon_cfg = load_yaml("country_carbon.yaml")["countries"]
    bucket_cfg = load_yaml("bucket.yaml")["bucket"]
    table_cfg = load_yaml("table.yaml")

    if args.site_id:
        sites_cfg = [s for s in sites_cfg if s["site_id"] == args.site_id]
        if not sites_cfg:
            logger.error("Site inconnu : %s", args.site_id)
            return 1

    now_utc = datetime.now(timezone.utc)
    run_id = now_utc.strftime("%Y%m%dT%H%M%SZ")
    collected_at_iso = now_utc.strftime("%Y-%m-%dT%H:%M:%SZ")
    run_date_str = now_utc.strftime("%Y-%m-%d")

    rng = random.Random(run_id)
    fieldnames = [col["name"] for col in table_cfg["table"]["schema"]]

    all_rows: list[dict[str, Any]] = []
    for site in sites_cfg:
        site_id = site["site_id"]
        logger.info("Collecte Open-Meteo pour %s (%s)...", site["city"], site_id)
        tariff = select_active_tariff(tariffs_cfg, site_id, run_date_str)
        country_carbon = carbon_cfg[site["country"]]
        site_rows = build_site_rows(
            site=site,
            tariff=tariff,
            country_carbon=country_carbon,
            run_id=run_id,
            collected_at_iso=collected_at_iso,
            rng=rng,
        )
        logger.info("  -> %d lignes recuperees pour %s", len(site_rows), site_id)
        all_rows.extend(site_rows)

    local_csv_path = LOCAL_OUTPUT_DIR / f"{run_id}.csv"
    write_csv(all_rows, fieldnames, local_csv_path)
    logger.info(
        "CSV local genere : %s (%d lignes au total)", local_csv_path, len(all_rows)
    )

    if args.dry_run:
        logger.info("Mode --dry-run actif : aucun envoi vers GCS ou BigQuery.")
        return 0

    project_id = os.getenv("GCP_PROJECT_ID")
    if not project_id:
        logger.error(
            "Variable d'environnement GCP_PROJECT_ID manquante (obligatoire hors --dry-run)."
        )
        return 1

    bucket_name = f"{project_id}-{bucket_cfg['suffix']}"
    blob_path = f"{bucket_cfg['raw_prefix']}/{run_id}.csv"
    gcs_uri = upload_to_gcs(local_csv_path, bucket_name, blob_path, project_id)

    load_gcs_to_bigquery(
        gcs_uri=gcs_uri,
        project_id=project_id,
        dataset_id=table_cfg["datasets"]["landing"],
        table_id=table_cfg["table"]["name"],
        schema_config=table_cfg["table"]["schema"],
    )
    return 0


if __name__ == "__main__":
    sys.exit(main())