"""
Conectores para fontes externas: REST API, banco de dados, CRM, ERP.
"""
import httpx
import polars as pl
from typing import Any
from tenacity import retry, stop_after_attempt, wait_exponential

from app.core.logging import get_logger

logger = get_logger("ingestion.connectors")


class APIConnector:
    """Conector genérico para REST APIs com paginação automática."""

    def __init__(self, config: dict[str, Any]):
        self.base_url: str = config["base_url"]
        self.headers: dict = config.get("headers", {})
        self.auth: dict | None = config.get("auth")
        self.pagination: dict | None = config.get("pagination")
        self.data_path: str | None = config.get("data_path")  # ex: "data.items"
        self.timeout: int = config.get("timeout_seconds", 30)

    @retry(stop=stop_after_attempt(3), wait=wait_exponential(min=1, max=10))
    async def fetch(self, endpoint: str, params: dict | None = None) -> pl.DataFrame:
        records: list[dict] = []
        url: str | None = f"{self.base_url}{endpoint}"
        page = 1

        async with httpx.AsyncClient(headers=self.headers, timeout=self.timeout) as client:
            while url:
                req_params = {**(params or {})}
                if self.pagination:
                    req_params[self.pagination.get("page_param", "page")] = page
                    req_params[self.pagination.get("size_param", "page_size")] = self.pagination.get("page_size", 100)

                response = await client.get(url, params=req_params)
                response.raise_for_status()
                body = response.json()

                # Navega pelo caminho de dados configurado
                data = body
                if self.data_path:
                    for key in self.data_path.split("."):
                        data = data.get(key, {})

                if isinstance(data, list):
                    records.extend(data)
                elif isinstance(data, dict):
                    records.append(data)

                # Detecta próxima página
                url = self._get_next_url(body, response)
                page += 1

                if not self.pagination or not url:
                    break

        logger.info("api_fetch_complete", endpoint=endpoint, total_records=len(records))
        return pl.from_dicts(records) if records else pl.DataFrame()

    def _get_next_url(self, body: dict, response: httpx.Response) -> str | None:
        if not self.pagination:
            return None
        next_key = self.pagination.get("next_key", "next")
        # Link header (padrão GitHub)
        link_header = response.headers.get("Link", "")
        if 'rel="next"' in link_header:
            for part in link_header.split(","):
                if 'rel="next"' in part:
                    return part.split(";")[0].strip().strip("<>")
        # Campo no body
        return body.get(next_key)


class DatabaseConnector:
    """Conector para bancos de dados via SQLAlchemy (PostgreSQL, MySQL, SQLite)."""

    def __init__(self, config: dict[str, Any]):
        self.connection_string: str = config["connection_string"]
        self.query: str = config.get("query", "")
        self.table: str | None = config.get("table")
        self.chunk_size: int = config.get("chunk_size", 10000)

    async def fetch(self) -> pl.DataFrame:
        import sqlalchemy as sa

        engine = sa.create_engine(self.connection_string, pool_pre_ping=True)
        query = self.query if self.query else f"SELECT * FROM {self.table}"

        with engine.connect() as conn:
            result = conn.execute(sa.text(query))
            columns = list(result.keys())
            rows = result.fetchall()

        logger.info("db_fetch_complete", rows=len(rows), columns=len(columns))
        return pl.DataFrame([dict(zip(columns, row)) for row in rows])


class CRMConnector:
    """Conector para CRMs populares (Salesforce, HubSpot, Pipedrive)."""

    SUPPORTED = {"salesforce", "hubspot", "pipedrive"}

    def __init__(self, config: dict[str, Any]):
        self.provider = config["provider"].lower()
        self.credentials = config["credentials"]
        self.entity = config.get("entity", "contacts")

        if self.provider not in self.SUPPORTED:
            raise ValueError(f"CRM não suportado: {self.provider}. Use: {self.SUPPORTED}")

    async def fetch(self) -> pl.DataFrame:
        match self.provider:
            case "hubspot":
                return await self._fetch_hubspot()
            case "salesforce":
                return await self._fetch_salesforce()
            case _:
                raise NotImplementedError(f"Conector {self.provider} em desenvolvimento")

    async def _fetch_hubspot(self) -> pl.DataFrame:
        connector = APIConnector({
            "base_url": "https://api.hubapi.com",
            "headers": {"Authorization": f"Bearer {self.credentials['access_token']}"},
            "data_path": "results",
            "pagination": {"next_key": "paging.next.link", "page_size": 100},
        })
        return await connector.fetch(f"/crm/v3/objects/{self.entity}")

    async def _fetch_salesforce(self) -> pl.DataFrame:
        # Usa simple_salesforce ou SOQL direto
        try:
            from simple_salesforce import Salesforce
        except ImportError:
            raise ImportError("Instale: pip install simple-salesforce")
        sf = Salesforce(
            username=self.credentials["username"],
            password=self.credentials["password"],
            security_token=self.credentials["security_token"],
        )
        soql = self.credentials.get("soql", f"SELECT Id, Name FROM {self.entity} LIMIT 1000")
        result = sf.query_all(soql)
        records = [r for r in result["records"]]
        return pl.from_dicts(records) if records else pl.DataFrame()
