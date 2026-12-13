import io
import json
import os
import time
from datetime import date, datetime, timedelta, timezone

import requests
from databricks.sdk import WorkspaceClient

# Caminho da pasta (Volume) que criamos dentro do Databricks
VOLUME_BASE_PATH = "/Volumes/workspace/landing/raw_api"

# Fuso horário de Brasília (UTC-3) para não pedir a data de "amanhã" à noite
BRASILIA_TZ = timezone(timedelta(hours=-3))

# Moedas e indicadores do Banco Central que vamos buscar
CURRENCIES = ["USD", "EUR", "GBP", "JPY", "CAD", "CHF"]
SGS_SERIES = {
    11: "selic_diaria",
    12: "cdi_diario",
    433: "ipca_mensal",
}

# Cabeçalho parecido com o de um navegador comum para evitar bloqueios
HEADERS = {
    "Accept": "application/json, text/plain, */*",
    "Accept-Language": "pt-BR,pt;q=0.9,en-US;q=0.8",
    "User-Agent": (
        "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
        "AppleWebKit/537.36 (KHTML, like Gecko) "
        "Chrome/131.0.0.0 Safari/537.36"
    ),
}


def fetch_json(url: str, max_attempts: int = 3) -> list | dict:
    """Acessa um link da API do Banco Central com até 3 tentativas se der falha temporária."""
    for attempt in range(1, max_attempts + 1):
        try:
            response = requests.get(url, headers=HEADERS, timeout=30)
            if response.status_code == 404:
                return []
            response.raise_for_status()
            return response.json()
        except requests.RequestException as exc:
            if attempt == max_attempts:
                raise RuntimeError(f"Erro ao acessar {url}: {exc}") from exc
            print(f"Tentativa {attempt} falhou ({exc}). Tentando novamente em 5s...")
            time.sleep(5)
    return []


def upload_jsonl(client: WorkspaceClient, path: str, records: list[dict]) -> None:
    """Salva uma lista de registros em JSON (1 registro por linha) e envia ao Databricks."""
    if not records:
        print(f"Nenhum registro encontrado para {path}. Envio ignorado.")
        return

    content = "\n".join(json.dumps(item, ensure_ascii=False) for item in records)
    client.files.upload(
        file_path=path,
        contents=io.BytesIO(content.encode("utf-8")),
        overwrite=True,
    )
    print(f"Enviado com sucesso: {path} ({len(records)} registros)")


def extract_ptax_moedas() -> list[dict]:
    """Busca a lista oficial de moedas da API PTAX."""
    url = "https://olinda.bcb.gov.br/olinda/servico/PTAX/versao/v1/odata/Moedas?$format=json"
    data = fetch_json(url)
    return data.get("value", []) if isinstance(data, dict) else []


def extract_ptax_cotacoes(start_date: date, end_date: date) -> list[dict]:
    """Busca as cotações diárias das moedas escolhidas no intervalo de datas."""
    # A API PTAX exige datas no formato americano: MM-DD-AAAA
    start_str = start_date.strftime("%m-%d-%Y")
    end_str = end_date.strftime("%m-%d-%Y")

    all_records: list[dict] = []
    for currency in CURRENCIES:
        url = (
            "https://olinda.bcb.gov.br/olinda/servico/PTAX/versao/v1/odata/"
            "CotacaoMoedaPeriodo(moeda=@moeda,dataInicial=@dataInicial,"
            "dataFinalCotacao=@dataFinalCotacao)"
            f"?@moeda='{currency}'&@dataInicial='{start_str}'"
            f"&@dataFinalCotacao='{end_str}'&$format=json"
        )
        data = fetch_json(url)
        rows = data.get("value", []) if isinstance(data, dict) else []
        for row in rows:
            row["currency_code"] = currency
            all_records.append(row)

    return all_records


def extract_sgs_indicadores(start_date: date, end_date: date) -> list[dict]:
    """Busca os indicadores econômicos (Selic, CDI e IPCA) na API SGS."""
    all_records: list[dict] = []
    for series_code, series_name in SGS_SERIES.items():
        # O IPCA é mensal, então buscamos pelo menos 90 dias para garantir retorno
        series_start = start_date
        if series_code == 433:
            min_ipca_start = end_date - timedelta(days=90)
            series_start = min(start_date, min_ipca_start)

        # A API SGS exige datas no formato brasileiro: dd/MM/aaaa
        start_str = series_start.strftime("%d/%m/%Y")
        end_str = end_date.strftime("%d/%m/%Y")

        url = (
            f"https://api.bcb.gov.br/dados/serie/bcdata.sgs.{series_code}/dados"
            f"?formato=json&dataInicial={start_str}&dataFinal={end_str}"
        )
        data = fetch_json(url)
        rows = data if isinstance(data, list) else []
        for row in rows:
            if isinstance(row, dict) and "data" in row and "valor" in row:
                row["series_code"] = series_code
                row["series_name"] = series_name
                all_records.append(row)

        time.sleep(1)

    return all_records


def main() -> None:
    # Quantos dias para trás buscar (padrão: 7 dias para cobrir finais de semana/feriados)
    days_back = int(os.getenv("DAYS_BACK", "7"))
    today = datetime.now(BRASILIA_TZ).date()
    start_date = today - timedelta(days=days_back)
    partition = f"ingestion_date={today.isoformat()}"

    print(f"Iniciando coleta do Banco Central de {start_date} até {today}...")

    # Conecta ao Databricks lendo automaticamente DATABRICKS_HOST e DATABRICKS_TOKEN
    client = WorkspaceClient()

    moedas = extract_ptax_moedas()
    upload_jsonl(
        client,
        f"{VOLUME_BASE_PATH}/ptax_moedas/{partition}/ptax_moedas.json",
        moedas,
    )

    cotacoes = extract_ptax_cotacoes(start_date, today)
    upload_jsonl(
        client,
        f"{VOLUME_BASE_PATH}/ptax_cotacoes/{partition}/ptax_cotacoes.json",
        cotacoes,
    )

    indicadores = extract_sgs_indicadores(start_date, today)
    upload_jsonl(
        client,
        f"{VOLUME_BASE_PATH}/sgs_indicadores/{partition}/sgs_indicadores.json",
        indicadores,
    )

    print("Coleta e envio finalizados com sucesso!")


if __name__ == "__main__":
    main()