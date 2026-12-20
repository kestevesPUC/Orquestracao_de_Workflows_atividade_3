"""Gravacao para auditoria: uma tabela no Postgres, somente com INSERT."""
import os

import psycopg2
from psycopg2.extras import Json


def _conectar():
    return psycopg2.connect(os.environ["AUDITORIA_DB"])


def gravar(tipo, data, coleta_id, dados):
    conexao = _conectar()
    with conexao, conexao.cursor() as cur:
        cur.execute(
            """CREATE TABLE IF NOT EXISTS resultado (
                   id serial PRIMARY KEY,
                   data_referencia date NOT NULL,
                   tipo text NOT NULL,
                   coleta_id text NOT NULL,
                   criado_em timestamptz NOT NULL DEFAULT now(),
                   dados jsonb NOT NULL)"""
        )
        cur.execute(
            "INSERT INTO resultado (data_referencia, tipo, coleta_id, dados) VALUES (%s, %s, %s, %s)",
            (data, tipo, coleta_id, Json(dados)),
        )
    conexao.close()


def ler_coleta(coleta_id):
    conexao = _conectar()
    with conexao, conexao.cursor() as cur:
        cur.execute(
            "SELECT data_referencia::text, dados FROM resultado "
            "WHERE tipo = 'coleta' AND coleta_id = %s ORDER BY id DESC LIMIT 1",
            (coleta_id,),
        )
        linha = cur.fetchone()
    conexao.close()
    if linha is None:
        raise ValueError(f"Coleta {coleta_id} nao encontrada")
    return linha
