import csv
from datetime import datetime
from pathlib import Path
from zoneinfo import ZoneInfo

import requests
from prefect import flow, get_run_logger, task
from prefect.blocks.system import Secret
from prefect.runtime import flow_run
from prefect.task_runners import ThreadPoolTaskRunner

from comum import gravar

CARTEIRA = Path(__file__).resolve().parent.parent / "carteira.csv"


def consultar(fonte, url, params):
    """GET sem deixar a URL (que pode conter a chave) aparecer em erros e logs."""
    try:
        resposta = requests.get(url, params=params, timeout=20)
    except requests.RequestException as erro:
        raise RuntimeError(f"{fonte}: erro de rede ({type(erro).__name__})") from None
    if resposta.status_code != 200:
        raise RuntimeError(f"{fonte}: HTTP {resposta.status_code}")
    return resposta.json()


@task(retries=3, retry_delay_seconds=[5, 15, 45], task_run_name="capturar-{municipio[municipio]}")
def capturar(municipio, hoje):
    local = {"latitude": municipio["latitude"], "longitude": municipio["longitude"]}
    meteo = consultar("Open-Meteo", "https://api.open-meteo.com/v1/forecast", {
        **local,
        "daily": "precipitation_sum",
        "current": "temperature_2m",
        "past_days": 30,
        "forecast_days": 7,
        "timezone": "America/Sao_Paulo",
    })
    owm = consultar("OpenWeatherMap", "https://api.openweathermap.org/data/2.5/weather", {
        "lat": local["latitude"],
        "lon": local["longitude"],
        "units": "metric",
        "appid": Secret.load("openweather-api-key").get(),
    })

    dias = list(zip(meteo["daily"]["time"], meteo["daily"]["precipitation_sum"]))
    # dado faltando vira falha: nunca tratar ausencia de medicao como 0 mm
    if any(chuva is None for _, chuva in dias):
        raise RuntimeError("Open-Meteo: dia sem dado de chuva")

    temp_meteo = meteo["current"]["temperature_2m"]
    temp_owm = owm["main"]["temp"]
    return {
        "chuva_30d_mm": round(sum(c for d, c in dias if d < hoje), 1),
        "previsao_7d_mm": round(sum(c for d, c in dias if d >= hoje), 1),
        "temp_open_meteo": temp_meteo,
        "temp_openweather": temp_owm,
        "suspeito": abs(temp_meteo - temp_owm) > 3,
        "resposta_open_meteo": meteo["daily"],  # guardado como prova
    }


@flow(task_runner=ThreadPoolTaskRunner(max_workers=10), log_prints=True)
def coleta():
    log = get_run_logger()
    hoje = datetime.now(ZoneInfo("America/Sao_Paulo")).date().isoformat()

    with open(CARTEIRA, encoding="utf-8") as arquivo:
        apolices = list(csv.DictReader(arquivo))
    # um item por municipio, mesmo com varias apolices
    municipios = list({
        a["municipio"]: {k: a[k] for k in ("municipio", "latitude", "longitude")}
        for a in apolices
    }.values())

    futuros = capturar.map(municipios, hoje=hoje)

    dados, falhas = {}, {}
    for municipio, futuro in zip(municipios, futuros):
        nome = municipio["municipio"]
        futuro.wait()
        if futuro.state.is_completed():
            dados[nome] = futuro.result()
        else:
            falhas[nome] = futuro.state.message
            log.error(f"FALHA em {nome}: {futuro.state.message}")

    suspeitos = [nome for nome, d in dados.items() if d["suspeito"]]
    for nome in suspeitos:
        log.warning(f"SUSPEITO {nome}: Open-Meteo {dados[nome]['temp_open_meteo']} C x "
                    f"OpenWeatherMap {dados[nome]['temp_openweather']} C")
    print(f"{len(dados)} coletados, {len(suspeitos)} suspeitos, {len(falhas)} com falha")

    # grava antes de falhar, para a auditoria registrar tambem os dias ruins
    gravar("coleta", hoje, flow_run.id, {"apolices": apolices, "municipios": dados, "falhas": falhas})

    if len(falhas) > 0.2 * len(municipios):
        raise RuntimeError(f"{len(falhas)} de {len(municipios)} municipios falharam (mais de 20%)")


if __name__ == "__main__":
    coleta()
