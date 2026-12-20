import csv
import json
import os

from datetime import datetime
from pathlib import Path
from typing import Any
from zoneinfo import ZoneInfo

import requests
from prefect import flow, get_run_logger, task
from prefect.blocks.system import Secret

DATA_DIR = Path(os.getenv("DATA_DIR", "/data"))
CARTEIRA_PATH = Path(os.getenv("CARTEIRA_PATH", "/opt/prefect/carteira.csv"))
SECRET_BLOCK_NAME = os.getenv("SECRET_BLOCK_NAME","")
TIMEZONE = ZoneInfo("America/Sao_Paulo")


@task(name="ler-municipios-unicos")
def ler_municipios_unicos(csv_path: Path) -> list[dict[str, Any]]:
    # Deduplicate policies by municipality so each API endpoint is queried only once
    municipios: dict[str, dict[str, Any]] = {}
    with csv_path.open("r", encoding="utf-8") as f:
        reader = csv.DictReader(f)
        for row in reader:
            nome = row["municipio"].strip()
            if nome not in municipios:
                municipios[nome] = {
                    "municipio": nome,
                    "lat": float(row["latitude"]),
                    "lon": float(row["longitude"]),
                }
    return list(municipios.values())


@task(name="coletar-municipio", retries=2, retry_delay_seconds=5)
def coletar_municipio(item: dict[str, Any], owm_api_key: str) -> dict[str, Any]:
    logger = get_run_logger()
    nome = item["municipio"]
    lat = item["lat"]
    lon = item["lon"]

    try:
        # 1. Open-Meteo: 30 past days + today + 6 forecast days
        om_url = "https://api.open-meteo.com/v1/forecast"
        om_params = {
            "latitude": lat,
            "longitude": lon,
            "daily": "precipitation_sum",
            "current": "temperature_2m",
            "past_days": 30,
            "forecast_days": 7,
            "timezone": "America/Sao_Paulo",
        }
        om_resp = requests.get(om_url, params=om_params, timeout=15)
        if om_resp.status_code != 200:
            raise RuntimeError(f"Open-Meteo HTTP {om_resp.status_code}")

        om_data = om_resp.json()
        precip_list = om_data["daily"]["precipitation_sum"]
        # First 30 items are past_days; remaining 7 are today + next 6 days
        acumulado_30d = sum(v for v in precip_list[:30] if v is not None)
        previsao_7d = sum(v for v in precip_list[30:] if v is not None)
        temp_om = float(om_data["current"]["temperature_2m"])

        # 2. OpenWeatherMap: current temperature in metric units
        # Avoid raise_for_status() because it exposes the full URL including appid
        owm_url = "https://api.openweathermap.org/data/2.5/weather"
        owm_params = {
            "lat": lat,
            "lon": lon,
            "units": "metric",
            "appid": owm_api_key,
        }
        owm_resp = requests.get(owm_url, params=owm_params, timeout=15)
        if owm_resp.status_code != 200:
            raise RuntimeError(f"OpenWeatherMap HTTP {owm_resp.status_code}")

        owm_data = owm_resp.json()
        temp_owm = float(owm_data["main"]["temp"])

        # Cross-validation rule: difference > 3 C flags data as suspicious
        diferenca = abs(temp_om - temp_owm)
        suspeito = diferenca > 3.0
        if suspeito:
            logger.warning(
                f"[{nome}] DADO SUSPEITO: Open-Meteo={temp_om:.1f}C vs "
                f"OpenWeatherMap={temp_owm:.1f}C (diff={diferenca:.1f}C)"
            )

        return {
            "municipio": nome,
            "status": "ok",
            "suspeito": suspeito,
            "acumulado_30d": round(acumulado_30d, 2),
            "previsao_7d": round(previsao_7d, 2),
            "temp_open_meteo": temp_om,
            "temp_open_weather": temp_owm,
            "diferenca_temp": round(diferenca, 2),
            "erro": None,
        }

    except Exception as exc:
        # Log the error per municipality and return a failure record so other cities keep running
        logger.error(f"[{nome}] Falha na coleta: {exc}")
        return {
            "municipio": nome,
            "status": "falha",
            "suspeito": False,
            "acumulado_30d": None,
            "previsao_7d": None,
            "temp_open_meteo": None,
            "temp_open_weather": None,
            "diferenca_temp": None,
            "erro": str(exc),
        }


@task(name="consolidar-e-salvar-coleta")
def consolidar_e_salvar_coleta(resultados: list[dict[str, Any]], data_ref: str) -> str:
    logger = get_run_logger()
    DATA_DIR.mkdir(parents=True, exist_ok=True)

    total = len(resultados)
    falhas = [r for r in resultados if r["status"] == "falha"]
    suspeitos = [r for r in resultados if r["suspeito"]]
    taxa_falha = (len(falhas) / total) if total > 0 else 1.0

    payload = {
        "data_referencia": data_ref,
        "total_municipios": total,
        "total_falhas": len(falhas),
        "total_suspeitos": len(suspeitos),
        "taxa_falha": round(taxa_falha, 4),
        "municipios": {r["municipio"]: r for r in resultados},
    }

    output_path = DATA_DIR / f"coleta_{data_ref}.json"
    output_path.write_text(json.dumps(payload, indent=2, ensure_ascii=False), encoding="utf-8")

    logger.info(
        f"Coleta {data_ref} salva em {output_path} | "
        f"Total={total}, Falhas={len(falhas)} ({taxa_falha:.1%}), Suspeitos={len(suspeitos)}"
    )

    # Fault tolerance threshold: fail the entire flow if more than 20% of municipalities fail
    if taxa_falha > 0.20:
        raise RuntimeError(
            f"Taxa de falha ({taxa_falha:.1%}) excedeu o limite permitido de 20% "
            f"({len(falhas)}/{total} municípios com erro)."
        )

    return str(output_path)


@flow(name="calango-coleta-diaria", log_prints=True)
def coleta_diaria(data_ref: str | None = None) -> str:
    logger = get_run_logger()
    if data_ref is None:
        data_ref = datetime.now(TIMEZONE).strftime("%Y-%m-%d")

    logger.info(f"Iniciando coleta diária para a data de referência {data_ref}")
    owm_api_key = Secret.load(SECRET_BLOCK_NAME).get()

    municipios = ler_municipios_unicos(CARTEIRA_PATH)
    logger.info(f"Municípios únicos identificados na carteira: {len(municipios)}")

    # Native Prefect parallel execution (fan-out)
    futuros = coletar_municipio.map(municipios, owm_api_key=owm_api_key)

    # Wait for all mapped tasks and persist audit file (fan-in)
    return consolidar_e_salvar_coleta(futuros, data_ref=data_ref)