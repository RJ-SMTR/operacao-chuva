from datetime import timedelta
from urllib.parse import urlencode

import geopandas as gpd
import numpy as np
import pandas as pd
import requests
from google.cloud import bigquery

# CRS geográfico (saída/entrada) e projetado métrico para o Rio (SIRGAS 2000 / UTM 23S)
CRS_GEO = 4326
CRS_PROJ = 31983

# Parâmetros da pipeline
VELOCIDADE_LIMIAR_PARADO = 3  # km/h; média < 3 => parado
JANELA_MOVEL_VELOCIDADE = 600  # segundos
# Buffer de rota usado pelo load_gps atual
BUFFER_ROTA_METROS = 50

GPS_API_URL = "https://dados.mobilidade.rio/gps/sppo"

# Tabelas de apoio
TABELA_GARAGEM = "rj-smtr.cadastro.garagem"
TABELA_BBOX = "rj-smtr.br_rj_riodejaneiro_geo.limite_geografico_caixa"
TABELA_REALOCACAO = "rj-smtr-staging.source_conecta.realocacao"

# Cache em memória
_cache = {}


# --------------------------------------------------------------------------- #
# Fetch + parsing da API
# --------------------------------------------------------------------------- #
def _parse_servico(linha_serie):
    """Replica staging_gps: regexp_extract([A-Z]+) || regexp_extract([0-9]+) (vetorizado)."""
    s = linha_serie.fillna("").astype(str)
    letras = s.str.extract(r"([A-Z]+)", expand=False).fillna("")
    numeros = s.str.extract(r"([0-9]+)", expand=False).fillna("")
    return letras + numeros


def _epoch_ms_para_sp(serie):
    """epoch ms (UTC) -> datetime em America/Sao_Paulo, tz-naive."""
    ts = pd.to_datetime(pd.to_numeric(serie, errors="coerce"), unit="ms", utc=True)
    return ts.dt.tz_convert("America/Sao_Paulo").dt.tz_localize(None)


def fetch_gps_api(datahora, bq_client=None):
    """
    Busca a janela de 1h [datahora-1h, datahora] da API e retorna
    (DataFrame de pings parseados, max(datetime_gps)).
    """
    data_inicial = datahora - timedelta(hours=1)
    fmt = "%Y-%m-%d %H:%M:%S"
    qs = urlencode(
        {
            "dataInicial": data_inicial.strftime(fmt),
            "dataFinal": datahora.strftime(fmt),
        }
    )
    resp = requests.get(f"{GPS_API_URL}?{qs}", timeout=120)
    resp.raise_for_status()
    data = resp.json()

    # Resposta de erro da API vem como objeto, não lista
    if isinstance(data, dict):
        raise RuntimeError(
            f"API GPS retornou erro: {data.get('DescricaoErro') or data}"
        )
    if not data:
        return _df_pings_vazio(), None

    df = pd.DataFrame(data)
    df = df.rename(columns={"ordem": "id_veiculo"})
    df["servico"] = _parse_servico(df["linha"])
    df["latitude"] = df["latitude"].str.replace(",", ".", regex=False).astype(float)
    df["longitude"] = df["longitude"].str.replace(",", ".", regex=False).astype(float)
    df["datetime_gps"] = _epoch_ms_para_sp(df["datahora"])
    df["datetime_envio"] = _epoch_ms_para_sp(df["datahoraenvio"])
    df["velocidade"] = pd.to_numeric(df["velocidade"], errors="coerce")
    df = df.dropna(subset=["latitude", "longitude", "datetime_gps"])

    # Filtro do staging: -20s <= (envio - gps) <= 60min
    diff = (df["datetime_envio"] - df["datetime_gps"]).dt.total_seconds()
    df = df[(diff >= -20) & (diff <= 3600)]

    # Realocação de serviço (aux_gps_realocacao): sobrescreve `servico` antes de
    # velocidade/fora_rota, igual à pipeline.
    df = _aplicar_realocacao(df, load_realocacao(datahora, bq_client))

    # Filtro bbox do município (aux_gps_filtrada / st_intersectsbox)
    box = _load_bbox(bq_client)
    df = df[
        df["latitude"].between(box["min_latitude"], box["max_latitude"])
        & df["longitude"].between(box["min_longitude"], box["max_longitude"])
    ]

    # Colapsa pings de timestamp duplicado no grão da velocidade
    # (id_veiculo, servico, datetime_gps). A API emite duplicatas (gap 0s) que,
    # com dt=0, gerariam velocidade 0 e enviesariam a média móvel p/ "parado".
    # Mantém o ping de envio mais recente.
    df = df.sort_values(
        ["id_veiculo", "servico", "datetime_gps", "datetime_envio"]
    ).drop_duplicates(["id_veiculo", "servico", "datetime_gps"], keep="last")

    df = df[
        ["id_veiculo", "servico", "latitude", "longitude", "datetime_gps", "velocidade"]
    ].reset_index(drop=True)
    max_ts = df["datetime_gps"].max() if len(df) else None
    return df, max_ts


def _df_pings_vazio():
    return pd.DataFrame(
        columns=[
            "id_veiculo",
            "servico",
            "latitude",
            "longitude",
            "datetime_gps",
            "velocidade",
        ]
    )


# --------------------------------------------------------------------------- #
# Loaders cacheados
# --------------------------------------------------------------------------- #
def _client(bq_client):
    if bq_client is not None:
        return bq_client

    return bigquery.Client(project="rj-smtr")


def _load_bbox(bq_client=None):
    if "bbox" not in _cache:
        q = f"""
        SELECT min_latitude, max_latitude, min_longitude, max_longitude
        FROM `{TABELA_BBOX}` LIMIT 1
        """
        row = _client(bq_client).query(q).to_dataframe().iloc[0]
        _cache["bbox"] = {
            "min_latitude": float(row["min_latitude"]),
            "max_latitude": float(row["max_latitude"]),
            "min_longitude": float(row["min_longitude"]),
            "max_longitude": float(row["max_longitude"]),
        }
    return _cache["bbox"]


def load_garagens(datahora, bq_client=None):
    """Polígonos de garagem vigentes (GeoDataFrame, CRS 4326)."""
    chave = ("garagens", datahora.date())
    if chave not in _cache:
        q = f"""
        SELECT geometry_wkt
        FROM `{TABELA_GARAGEM}`
        WHERE inicio_vigencia <= DATE("{datahora.date()}")
          AND (fim_vigencia IS NULL OR fim_vigencia >= DATE("{datahora.date()}"))
          AND geometry_wkt IS NOT NULL
        """
        df = _client(bq_client).query(q).to_dataframe()
        geom = gpd.GeoSeries.from_wkt(df["geometry_wkt"])
        _cache[chave] = gpd.GeoDataFrame(geometry=geom, crs=CRS_GEO)
    return _cache[chave]


def load_shapes_servico(data_versao_gtfs, bq_client=None):
    """Shapes dissolvidos por serviço."""
    chave = ("shapes", data_versao_gtfs)
    if chave not in _cache:
        q = f"""
        SELECT t2.trip_short_name AS servico, ST_ASTEXT(t1.shape) AS shape_wkt
        FROM (
            SELECT shape_id, shape
            FROM `rj-smtr.gtfs.shapes_geom`
            WHERE feed_start_date = "{data_versao_gtfs}"
        ) t1
        INNER JOIN (
            SELECT DISTINCT trip_short_name, shape_id
            FROM `rj-smtr.gtfs.trips`
            WHERE feed_start_date = "{data_versao_gtfs}"
        ) t2
        USING (shape_id)
        WHERE t2.trip_short_name IS NOT NULL
        """
        df = _client(bq_client).query(q).to_dataframe()
        gdf = gpd.GeoDataFrame(
            df[["servico"]],
            geometry=gpd.GeoSeries.from_wkt(df["shape_wkt"]),
            crs=CRS_GEO,
        )
        # Une todos os shapes de um mesmo serviço numa única geometria
        gdf = gdf.dissolve(by="servico")
        _cache[chave] = gdf
    return _cache[chave]


def load_realocacao(datahora, bq_client=None):
    """
    Realocações de serviço vigentes na janela [datahora-1h, datahora].
    Replica staging_realocacao + filtros do aux_gps_realocacao (fonte conecta).
    Retorna DataFrame: id_veiculo, servico, datetime_entrada, datetime_saida,
    datetime_realocado, datetime_captura.
    """
    inicio = datahora - timedelta(hours=1)
    fmt = "%Y-%m-%d %H:%M:%S"
    q = f"""
    WITH src AS (
      SELECT
        SAFE_CAST(id_veiculo AS STRING) id_veiculo,
        CONCAT(
          IFNULL(REGEXP_EXTRACT(JSON_VALUE(content,'$.servico'), r'[A-Z]+'), ''),
          IFNULL(REGEXP_EXTRACT(JSON_VALUE(content,'$.servico'), r'[0-9]+'), '')
        ) servico,
        DATETIME(PARSE_TIMESTAMP('%Y-%m-%dT%H:%M:%SZ',
          JSON_VALUE(content,'$.datetime_operacao')), "America/Sao_Paulo") datetime_operacao,
        DATETIME(PARSE_TIMESTAMP('%Y-%m-%dT%H:%M:%SZ',
          JSON_VALUE(content,'$.datetime_entrada')), "America/Sao_Paulo") datetime_entrada,
        CASE WHEN JSON_VALUE(content,'$.datetime_saida')
                IN ('1971-01-01 00:00:00-0300','1971-01-01T03:00:00Z') THEN NULL
             ELSE DATETIME(PARSE_TIMESTAMP('%Y-%m-%dT%H:%M:%SZ',
                JSON_VALUE(content,'$.datetime_saida')), "America/Sao_Paulo") END datetime_saida,
        DATETIME(PARSE_TIMESTAMP('%Y-%m-%d %H:%M:%S%Ez', timestamp_captura),
          "America/Sao_Paulo") datetime_captura
      FROM `{TABELA_REALOCACAO}`
      WHERE data BETWEEN DATE("{inicio.date()}") AND DATE("{datahora.date()}")
    )
    SELECT DISTINCT
      id_veiculo, servico, datetime_entrada,
      COALESCE(datetime_saida, datetime_operacao) AS datetime_saida,
      datetime_operacao AS datetime_realocado,
      datetime_captura
    FROM src
    WHERE DATETIME_DIFF(datetime_operacao, datetime_entrada, MINUTE) BETWEEN 0 AND 60
      AND (COALESCE(datetime_saida, datetime_operacao) >= DATETIME("{inicio.strftime(fmt)}")
           OR datetime_operacao >= DATETIME("{inicio.strftime(fmt)}"))
    """
    return _client(bq_client).query(q).to_dataframe()


def _aplicar_realocacao(df, realoc):
    """Sobrescreve `servico` dos pings realocados (aux_gps_realocacao)."""
    if realoc is None or len(realoc) == 0 or len(df) == 0:
        return df
    base = df[["id_veiculo", "datetime_gps"]].reset_index()  # coluna 'index' = id do ping
    m = base.merge(realoc, on="id_veiculo")
    m = m[
        (m["datetime_gps"] >= m["datetime_entrada"])
        & (m["datetime_gps"] <= m["datetime_saida"])
    ]
    if len(m) == 0:
        return df
    # Mantém a realocação mais recente por ping (captura desc, operacao desc)
    m = m.sort_values(["datetime_captura", "datetime_realocado"]).drop_duplicates(
        "index", keep="last"
    )
    override = m.set_index("index")["servico"]
    df = df.copy()
    df.loc[override.index, "servico"] = override.values
    return df


# --------------------------------------------------------------------------- #
# Cálculo dos indicadores
# --------------------------------------------------------------------------- #
def _velocidade_media_movel(df):
    """Média móvel temporal de 600s da velocidade, por (id_veiculo, servico)."""

    def por_grupo(sub):
        t = (sub["datetime_gps"].astype("int64") // 10**9).to_numpy()
        v = sub["vel"].to_numpy(dtype=float)
        cs = np.concatenate([[0.0], np.cumsum(v)])
        lo = np.searchsorted(t, t - JANELA_MOVEL_VELOCIDADE, side="left")
        idx = np.arange(1, len(sub) + 1)
        cnt = idx - lo
        soma = cs[idx] - cs[lo]
        return pd.Series(soma / cnt, index=sub.index)

    return (
        df.groupby(["id_veiculo", "servico"], sort=False, group_keys=False)
        .apply(por_grupo)
        .reindex(df.index)
    )


def _janela_contagem(df, coluna, n):
    """sum(coluna) OVER (ROWS BETWEEN n PRECEDING AND CURRENT ROW) = n (por veículo)."""
    soma = (
        df.groupby(["servico", "id_veiculo"], sort=False)[coluna]
        .rolling(n + 1, min_periods=1)
        .sum()
        .reset_index(level=[0, 1], drop=True)
        .reindex(df.index)
    )
    return soma == n


def compute_gps_indicators(
    df_pings, datahora, shapes_gdf, garagens_gdf, ping_level=False
):
    """
    Recebe os pings crus da API e devolve um DataFrame com as colunas servico, id_veiculo, latitude, longitude,
    posicao_veiculo [WKT], timestamp_gps + 6 indicadores, já filtrado para a
    janela [datahora-15min, datahora].

    Se `ping_level=True`, retorna o frame no grão do ping (sem janelas e sem o
    filtro final de 15min), com `indicador_veiculo_parado` e
    `indicador_veiculo_fora_rota` por ping — útil para a verificação de paridade.
    """
    colunas_saida = [
        "servico",
        "id_veiculo",
        "timestamp_gps",
        "latitude",
        "longitude",
        "posicao_veiculo",
        "indicador_veiculo_parado_10_min",
        "indicador_veiculo_parado_30_min",
        "indicador_veiculo_parado_1_hora",
        "indicador_veiculo_fora_rota_10_min",
        "indicador_veiculo_fora_rota_30_min",
        "indicador_veiculo_fora_rota_1_hora",
    ]
    if df_pings is None or len(df_pings) == 0:
        return pd.DataFrame(columns=colunas_saida)

    df = df_pings.sort_values(["id_veiculo", "servico", "datetime_gps"]).reset_index(
        drop=True
    )

    # Geometria: pontos em 4326 e cópia projetada (metros) para distâncias
    pts = gpd.GeoSeries(
        gpd.points_from_xy(df["longitude"], df["latitude"]), crs=CRS_GEO
    )
    pts_proj = pts.to_crs(CRS_PROJ)
    df["x"] = pts_proj.x.to_numpy()
    df["y"] = pts_proj.y.to_numpy()

    # --- velocidade por delta de posição + média móvel 600s -> em movimento ---
    grp = df.groupby(["id_veiculo", "servico"], sort=False)
    prev_t = grp["datetime_gps"].shift()
    prev_x = grp["x"].shift()
    prev_y = grp["y"].shift()
    dt = (df["datetime_gps"] - prev_t).dt.total_seconds()
    dist = np.sqrt((df["x"] - prev_x) ** 2 + (df["y"] - prev_y) ** 2)
    df["vel"] = np.where(dt > 0, dist / dt * 3.6, 0.0)
    df["vel"] = df["vel"].fillna(0.0)
    vel_media = _velocidade_media_movel(df)
    df["vel_media"] = vel_media.to_numpy()
    em_movimento = vel_media >= VELOCIDADE_LIMIAR_PARADO

    # --- em garagem (interseção com polígonos) ---
    gdf_pts = gpd.GeoDataFrame(df[["id_veiculo"]], geometry=pts.to_numpy(), crs=CRS_GEO)
    if garagens_gdf is not None and len(garagens_gdf):
        joined = gpd.sjoin(
            gdf_pts[["geometry"]],
            garagens_gdf[["geometry"]],
            how="left",
            predicate="intersects",
        )
        em_garagem = (
            joined["index_right"].notna().groupby(level=0).any().reindex(df.index)
        ).fillna(False)
    else:
        em_garagem = pd.Series(False, index=df.index)

    # indicador_veiculo_parado = NÃO em movimento E NÃO em garagem
    df["indicador_veiculo_parado"] = (
        ((~em_movimento) & (~em_garagem)).astype(int).to_numpy()
    )

    # --- fora de rota: distância > 50m ao shape do serviço (ou sem shape) ---
    if shapes_gdf is not None and len(shapes_gdf):
        shapes_proj = shapes_gdf.to_crs(CRS_PROJ)["geometry"]
        matched = gpd.GeoSeries(
            df["servico"].map(shapes_proj).to_numpy(), index=df.index, crs=CRS_PROJ
        )
        dist_rota = gpd.GeoSeries(
            pts_proj.to_numpy(), index=df.index, crs=CRS_PROJ
        ).distance(matched)
        dentro_rota = dist_rota <= BUFFER_ROTA_METROS  # NaN -> False
    else:
        dentro_rota = pd.Series(False, index=df.index)
    df["indicador_veiculo_fora_rota"] = (
        (~dentro_rota.fillna(False)).astype(int).to_numpy()
    )

    # Espelha gps_rota (rn=1): uma linha por (id_veiculo, datetime_gps), mantendo
    # o menor indicador_veiculo_fora_rota (i.e., o serviço/rota mais "em rota").
    df = df.sort_values(
        ["id_veiculo", "datetime_gps", "indicador_veiculo_fora_rota"]
    ).drop_duplicates(["id_veiculo", "datetime_gps"], keep="first")

    df["timestamp_gps"] = df["datetime_gps"]
    if ping_level:
        return df[
            [
                "servico",
                "id_veiculo",
                "timestamp_gps",
                "indicador_veiculo_parado",
                "indicador_veiculo_fora_rota",
                "vel_media",
                "velocidade",
            ]
        ].reset_index(drop=True)

    # --- janelas (contagem de linhas), mesma lógica do SQL anterior ---
    df = df.sort_values(["servico", "id_veiculo", "timestamp_gps"]).reset_index(
        drop=True
    )
    for n, sufixo in [(10, "10_min"), (30, "30_min"), (60, "1_hora")]:
        df[f"indicador_veiculo_parado_{sufixo}"] = _janela_contagem(
            df, "indicador_veiculo_parado", n
        )
        df[f"indicador_veiculo_fora_rota_{sufixo}"] = _janela_contagem(
            df, "indicador_veiculo_fora_rota", n
        )

    # posicao_veiculo como WKT (espelha ST_GEOGPOINT -> to_dataframe do BQ)
    df["posicao_veiculo"] = (
        gpd.GeoSeries(gpd.points_from_xy(df["longitude"], df["latitude"]), crs=CRS_GEO)
        .to_wkt()
        .to_numpy()
    )

    # Saída: somente a janela final de 15 min
    inicio = datahora - timedelta(minutes=15)
    df = df[(df["timestamp_gps"] >= inicio) & (df["timestamp_gps"] <= datahora)]
    return df[colunas_saida].reset_index(drop=True)
