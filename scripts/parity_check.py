"""
Verificação de paridade do indicador `indicador_veiculo_parado`.

Compara, no GRÃO DO PING, o valor calculado pelo novo caminho (API pública +
geopandas, em `src/gps_api.py`) com o da view BigQuery
`rj-smtr.br_rj_riodejaneiro_veiculos.gps_sppo_15_minutos` (calculado pela
pipeline `treatment__gps_sppo`).

Isola a lógica que importa replicar (velocidade por delta de posição + média
móvel 600s, e interseção com garagem). As janelas 10/30/60min NÃO são comparadas
aqui porque a view é um buffer rolante de ~15min e não guarda histórico
suficiente p/ 30/60min (limitação que o novo caminho corrige usando 1h da API).

Rodar com ADC (gcloud auth application-default login):

    .venv/bin/python scripts/parity_check.py
"""

import os
import sys
from datetime import datetime, timedelta

import pandas as pd
import pytz

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "src"))
import gps_api  # noqa: E402

DATA_VERSAO_GTFS = "2024-01-02"  # mesmo valor usado em src/tasks.py:main


def get_client():
    # Usa ADC (gcloud auth application-default login) por padrão.
    from google.cloud import bigquery

    return bigquery.Client(project="rj-smtr")


def view_pings(client, janela_min=12):
    """Pega, numa só query, o que a view tem na sua janela mais recente."""
    sql = f"""
    WITH base AS (
      SELECT id_veiculo, timestamp_gps, indicador_veiculo_parado
      FROM `rj-smtr.br_rj_riodejaneiro_veiculos.gps_sppo_15_minutos`
      WHERE data >= DATE_SUB(CURRENT_DATE("America/Sao_Paulo"), INTERVAL 1 DAY)
    )
    SELECT * FROM base
    WHERE timestamp_gps >= (
      SELECT DATETIME_SUB(MAX(timestamp_gps), INTERVAL {janela_min} MINUTE) FROM base
    )
    """
    return client.query(sql).to_dataframe()


def main():
    client = get_client()

    # --- view (ground truth da pipeline); buffer ~15min, às vezes defasado ---
    antigo = view_pings(client)
    if not len(antigo):
        print("View sem dados agora (buffer vazio/defasado). Tente de novo.")
        return
    antigo["timestamp_gps"] = pd.to_datetime(antigo["timestamp_gps"])
    datahora = antigo["timestamp_gps"].max().to_pydatetime()
    print("datahora (max da view):", datahora)

    # --- novo caminho (ping-level), ancorado na janela da view ---
    # A view é um buffer rolante de ~15min e calcula a média móvel 600s sobre o
    # histórico que tem. Para uma comparação maçã-com-maçã, truncamos o histórico
    # da API ao início do buffer da view (senão a nossa média 600s usa 1h cheia e
    # diverge — mais correta, porém diferente do buffer).
    buf_min = antigo["timestamp_gps"].min().to_pydatetime()
    df_pings, _ = gps_api.fetch_gps_api(datahora, bq_client=client)
    df_pings = df_pings[df_pings["datetime_gps"] >= buf_min]
    shapes = gps_api.load_shapes_servico(DATA_VERSAO_GTFS, bq_client=client)
    garagens = gps_api.load_garagens(datahora, bq_client=client)
    novo = gps_api.compute_gps_indicators(
        df_pings, datahora, shapes, garagens, ping_level=True
    )
    novo["timestamp_gps"] = pd.to_datetime(novo["timestamp_gps"])
    print(f"novo(pings 1h)={len(novo)} | view(~15min)={len(antigo)}")
    print(
        "view janela:",
        antigo["timestamp_gps"].min(),
        "->",
        antigo["timestamp_gps"].max(),
    )

    m = novo.merge(antigo, on=["id_veiculo", "timestamp_gps"], suffixes=("_novo", "_view"))
    print(f"pings casados (id_veiculo+timestamp): {len(m)}")
    if not len(m):
        print("Sem casamento — verifique timezone/janela.")
        return

    a = m["indicador_veiculo_parado_novo"].fillna(0).astype(int)
    b = m["indicador_veiculo_parado_view"].fillna(0).astype(int)
    print(f"\nCONCORDÂNCIA indicador_veiculo_parado: {(a == b).mean()*100:.2f}%")
    print(f"  novo parado=1: {a.sum()} | view parado=1: {b.sum()}")
    print("  matriz de confusão (novo x view):")
    print(pd.crosstab(a.rename("novo"), b.rename("view")))


if __name__ == "__main__":
    main()
