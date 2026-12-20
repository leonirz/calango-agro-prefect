import csv
import json
import os
from datetime import datetime
from pathlib import Path
from typing import Any
from zoneinfo import ZoneInfo

from prefect import flow, get_run_logger, task

DATA_DIR = Path(os.getenv("DATA_DIR", "/data"))
CARTEIRA_PATH = Path(os.getenv("CARTEIRA_PATH", "/opt/prefect/carteira.csv"))
TIMEZONE = ZoneInfo("America/Sao_Paulo")


@task(name="carregar-coleta-do-dia")
def carregar_coleta_do_dia(data_ref: str) -> dict[str, Any]:
    coleta_path = DATA_DIR / f"coleta_{data_ref}.json"
    if not coleta_path.exists():
        raise FileNotFoundError(f"Arquivo de coleta não encontrado para {data_ref}: {coleta_path}")
    return json.loads(coleta_path.read_text(encoding="utf-8"))


@task(name="avaliar-apolices")
def avaliar_apolices(coleta: dict[str, Any], csv_path: Path) -> list[dict[str, Any]]:
    logger = get_run_logger()
    dados_municipios = coleta["municipios"]
    decisoes: list[dict[str, Any]] = []

    with csv_path.open("r", encoding="utf-8") as f:
        reader = csv.DictReader(f)
        for row in reader:
            apolice_id = row["apolice"].strip()
            municipio = row["municipio"].strip()
            limite_chuva_mm = float(row["limite_chuva_mm"])
            valor_segurado = float(row["valor_segurado"])
            fator = float(row["fator"])

            info = dados_municipios.get(municipio)
            if not info or info["status"] == "falha" or info["suspeito"]:
                motivo = "municipio_ausente" if not info else (
                    "falha_coleta" if info["status"] == "falha" else "dado_suspeito"
                )
                logger.warning(f"[CONFERÊNCIA MANUAL] Apólice {apolice_id} ({municipio}) - {motivo}")
                decisoes.append({
                    "apolice_id": apolice_id,
                    "municipio": municipio,
                    "decisao": "conferencia_manual",
                    "motivo": motivo,
                    "valor_indenizacao": 0.0,
                })
                continue

            acumulado_30d = float(info["acumulado_30d"])
            previsao_7d = float(info["previsao_7d"])

            if acumulado_30d < limite_chuva_mm:
                valor_indenizacao = round(valor_segurado * fator, 2)
                logger.info(
                    f"[INDENIZAÇÃO] Apólice {apolice_id} ({municipio}) | "
                    f"acumulado_30d={acumulado_30d}mm < limite={limite_chuva_mm}mm | "
                    f"valor=R$ {valor_indenizacao:.2f}"
                )
                decisoes.append({
                    "apolice_id": apolice_id,
                    "municipio": municipio,
                    "decisao": "indenizacao",
                    "acumulado_30d": acumulado_30d,
                    "previsao_7d": previsao_7d,
                    "valor_indenizacao": valor_indenizacao,
                })
            elif limite_chuva_mm <= acumulado_30d <= 1.2 * limite_chuva_mm and previsao_7d < 5.0:
                logger.info(
                    f"[ALERTA] Apólice {apolice_id} ({municipio}) | "
                    f"acumulado_30d={acumulado_30d}mm | previsao_7d={previsao_7d}mm"
                )
                decisoes.append({
                    "apolice_id": apolice_id,
                    "municipio": municipio,
                    "decisao": "alerta",
                    "acumulado_30d": acumulado_30d,
                    "previsao_7d": previsao_7d,
                    "valor_indenizacao": 0.0,
                })
            else:
                decisoes.append({
                    "apolice_id": apolice_id,
                    "municipio": municipio,
                    "decisao": "normal",
                    "acumulado_30d": acumulado_30d,
                    "previsao_7d": previsao_7d,
                    "valor_indenizacao": 0.0,
                })

    return decisoes


@task(name="salvar-decisoes")
def salvar_decisoes(decisoes: list[dict[str, Any]], data_ref: str) -> str:
    logger = get_run_logger()
    DATA_DIR.mkdir(parents=True, exist_ok=True)
    output_path = DATA_DIR / f"decisoes_{data_ref}.json"

    resumo = {
        "data_referencia": data_ref,
        "total_apolices": len(decisoes),
        "indenizacoes": sum(1 for d in decisoes if d["decisao"] == "indenizacao"),
        "alertas": sum(1 for d in decisoes if d["decisao"] == "alerta"),
        "conferencia_manual": sum(1 for d in decisoes if d["decisao"] == "conferencia_manual"),
        "decisoes": decisoes,
    }
    output_path.write_text(json.dumps(resumo, indent=2, ensure_ascii=False), encoding="utf-8")
    logger.info(f"Decisões salvas em {output_path} | resumo={resumo['indenizacoes']} indenizações, "
                f"{resumo['alertas']} alertas, {resumo['conferencia_manual']} manuais")
    return str(output_path)


@flow(name="calango-indenizacao-diaria", log_prints=True)
def indenizacao_diaria(data_ref: str | None = None) -> str:
    if data_ref is None:
        data_ref = datetime.now(TIMEZONE).strftime("%Y-%m-%d")

    coleta = carregar_coleta_do_dia(data_ref)
    decisoes = avaliar_apolices(coleta, CARTEIRA_PATH)
    return salvar_decisoes(decisoes, data_ref)