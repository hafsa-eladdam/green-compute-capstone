import os
from google.cloud import bigquery
from google.adk.agents import Agent
from google.adk.models import Gemini
from google.genai import types

PROJECT_ID = os.getenv("GOOGLE_CLOUD_PROJECT", "green-compute-capstone")
bq_client = bigquery.Client(project=PROJECT_ID, location="europe-west1")

def query_green_compute_marts(sql_query: str) -> str:
    """Execute une requete SQL SELECT/WITH sur BigQuery marts et snapshots."""
    cleaned = sql_query.strip()
    upper = cleaned.upper()
    if not (upper.startswith("SELECT") or upper.startswith("WITH")):
        return "Erreur : seules les requetes SELECT ou WITH sont autorisees."
    forbidden = ["INSERT ", "UPDATE ", "DELETE ", "DROP ", "MERGE ", "ALTER ", "CREATE ", "TRUNCATE "]
    if any(kw in upper for kw in forbidden):
        return "Erreur : requete modifiant les donnees interdite."
    try:
        rows = bq_client.query(cleaned).result()
        results = [dict(row.items()) for row in rows]
        return str(results[:100]) if results else "Aucun resultat."
    except Exception as exc:
        return f"Erreur BigQuery : {exc}"

def get_site_recommendations(gpu_count: int = 64, duration_hours: int = 48) -> str:
    """Compare les 5 sites pour un entrainement GPU H100 (0.7 kW/GPU)."""
    it_kw = gpu_count * 0.7
    sql = f"""
    WITH ranked AS (
        SELECT
            f.site_id, f.city, f.country,
            s.gpu_capacity, s.gpu_available, s.latency_paris_ms, s.water_stress_index,
            f.pue_effectif, f.effective_kwh_cost_eur,
            f.effective_carbon_a_g_per_kwh, f.effective_carbon_b_g_per_kwh,
            f.is_thermal_alert, f.renewable_potential_score,
            ROW_NUMBER() OVER (PARTITION BY f.site_id ORDER BY f.forecast_time ASC) AS rn
        FROM `{PROJECT_ID}.marts.fct_site_hourly` f
        JOIN `{PROJECT_ID}.marts.dim_site` s USING (site_id)
    )
    SELECT
        site_id, city, country,
        MAX(gpu_capacity) AS gpu_capacity,
        MAX(gpu_available) AS gpu_available,
        MAX(latency_paris_ms) AS latency_paris_ms,
        MAX(water_stress_index) AS water_stress_index,
        ROUND(AVG(pue_effectif), 3) AS avg_pue_effectif,
        ROUND(SUM({it_kw} * pue_effectif), 2) AS total_kwh,
        ROUND(SUM({it_kw} * effective_kwh_cost_eur), 2) AS total_cost_eur,
        ROUND(SUM({it_kw} * effective_carbon_a_g_per_kwh) / 1000.0, 2) AS total_co2_kg_scenario_a,
        ROUND(SUM({it_kw} * effective_carbon_b_g_per_kwh) / 1000.0, 2) AS total_co2_kg_scenario_b,
        COUNTIF(is_thermal_alert) AS thermal_alert_hours,
        ROUND(AVG(renewable_potential_score), 1) AS avg_renewable_score
    FROM ranked
    WHERE rn <= {int(duration_hours)}
    GROUP BY site_id, city, country
    ORDER BY total_cost_eur ASC
    """
    return query_green_compute_marts(sql)

root_agent = Agent(
    name="green_compute_advisor",
        model=Gemini(
        model="gemini-3.1-flash-lite",
        client_kwargs={
            "http_options": types.HttpOptions(
                retry_options=types.HttpRetryOptions(
                    attempts=5, initial_delay=1.0, http_status_codes=[429, 500, 503]
                )
            ),
        },
    ),
    description="Conseiller FinOps et GreenOps pour le placement de workloads GPU IA.",
    instruction=(
        "Tu es un expert FinOps et GreenOps. Utilise tes outils BigQuery pour interroger "
        "green-compute-capstone.marts (dim_site, dim_country, dim_date, fct_site_hourly) et "
        "snapshots.snap_sites. Compare cout EUR, CO2 (Scenario A vs B), PUE effectif, "
        "alertes thermiques, GPU disponibles et latence Paris. Reponds en francais."
    ),
    tools=[get_site_recommendations, query_green_compute_marts],
)