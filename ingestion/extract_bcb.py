import io
import json
import os
import time
from datetime import date, datetime, timedelta, timezone
from urllib.parse import quote

import requests
from databricks.sdk import WorkspaceClient

# Caminho da pasta (Volume) que criamos dentro do Databricks
VOLUME_BASE_PATH = "/Volumes/workspace/landing/raw_api"

# Fuso horário de Brasília (UTC-3)
BRASILIA_TZ = timezone(timedelta(hours=-3))

# Moedas e indicadores do Boletim Focus (mesmo servidor olinda.bcb.gov.br)
CURRENCIES = ["USD", "EUR", "GBP", "JPY", "CAD", "CHF"]
FOCUS_INDICATORS = ["Selic", "IPCA", "PIB Total"]

HEADERS = {
    "Accept": "application/json",
    "User-Agent": "bcb-lakehouse-databricks/1.0",
}


def fetch_json(url: str, max_attempts: int = 3) -> list | dict:
    """Acessa um link da API do Banco Central com até 3 tentativas se der falha temporária."""
    for attempt in range(1, max_attempts + 1):
        try:
            response = requests.get(url, headers=HEADERS, timeout=30)
            if response.status_code == 404:
                return []
            if not response.ok:
                print(f"Resposta do servidor ({response.status_code}): {response.text[:300]}")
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


def extract_focus_expectativas(start_date: date) -> list[dict]:
    """Busca as expectativas anuais do Boletim Focus para Selic, IPCA e PIB Total."""
    base_url = (
        "https://olinda.bcb.gov.br/olinda/servico/Expectativas/versao/v1/odata/"
        "ExpectativasMercadoAnuais"
    )
    start_str = start_date.isoformat()

    all_records: list[dict] = []
    for indicator in FOCUS_INDICATORS:
        # Monta o filtro usando %20 nos espaços e mantendo $ e aspas simples como o Olinda exige
        filter_expr = (
            f"Indicador eq '{indicator}' and Data ge '{start_str}' and baseCalculo eq 0"
        )
        encoded_filter = quote(filter_expr, safe="'")
        url = f"{base_url}?$filter={encoded_filter}&$top=5000&$format=json"

        data = fetch_json(url)
        rows = data.get("value", []) if isinstance(data, dict) else []
        all_records.extend(rows)

    return all_records


def main() -> None:
    days_back = int(os.getenv("DAYS_BACK", "7"))
    today = datetime.now(BRASILIA_TZ).date()
    start_date = today - timedelta(days=days_back)
    partition = f"ingestion_date={today.isoformat()}"

    print(f"Iniciando coleta do Banco Central de {start_date} até {today}...")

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

    expectativas = extract_focus_expectativas(start_date)
    upload_jsonl(
        client,
        f"{VOLUME_BASE_PATH}/focus_expectativas/{partition}/focus_expectativas.json",
        expectativas,
    )

    print("Coleta e envio finalizados com sucesso!")


if __name__ == "__main__":
    main()