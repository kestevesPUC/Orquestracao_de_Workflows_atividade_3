from prefect import flow, task

from comum import gravar, ler_coleta


@task
def decidir(apolice, municipios):
    dados = municipios.get(apolice["municipio"])
    resultado = {"apolice": apolice["apolice"], "municipio": apolice["municipio"], "valor": 0.0}

    if dados is None or dados["suspeito"]:
        return {**resultado, "decisao": "conferencia_manual",
                "motivo": "falha na coleta" if dados is None else "temperaturas divergentes"}

    chuva = dados["chuva_30d_mm"]
    limite = float(apolice["limite_chuva_mm"])
    resultado["chuva_30d_mm"] = chuva
    if chuva < limite:
        valor = round(float(apolice["valor_segurado"]) * float(apolice["fator"]), 2)
        return {**resultado, "decisao": "indenizar", "valor": valor}
    if chuva <= 1.2 * limite and dados["previsao_7d_mm"] < 5:
        return {**resultado, "decisao": "alerta"}
    return {**resultado, "decisao": "sem_acao"}


@flow(log_prints=True)
def indenizacao(coleta_id: str):
    # a Automation envia "prefect.flow-run.<id>"
    coleta_id = coleta_id.removeprefix("prefect.flow-run.")
    data, coleta = ler_coleta(coleta_id)

    # sao 40 apolices e a conta e trivial: chamada direta, sem paralelizar
    decisoes = [decidir(a, coleta["municipios"]) for a in coleta["apolices"]]
    gravar("indenizacao", data, coleta_id, {"decisoes": decisoes})

    por_tipo = {t: [d for d in decisoes if d["decisao"] == t]
                for t in ("indenizar", "alerta", "conferencia_manual")}

    print(f"Data de referencia: {data}")
    for d in por_tipo["indenizar"]:
        print(f"INDENIZAR {d['apolice']} {d['municipio']}: R$ {d['valor']:,.2f} ({d['chuva_30d_mm']} mm)")
    for d in por_tipo["alerta"]:
        print(f"ALERTA {d['apolice']} {d['municipio']}: {d['chuva_30d_mm']} mm")
    for d in por_tipo["conferencia_manual"]:
        print(f"CONFERENCIA {d['apolice']} {d['municipio']}: {d['motivo']}")
    total = sum(d["valor"] for d in por_tipo["indenizar"])
    print(f"Total: {len(por_tipo['indenizar'])} indenizacoes (R$ {total:,.2f}), "
          f"{len(por_tipo['alerta'])} alertas, {len(por_tipo['conferencia_manual'])} em conferencia")
