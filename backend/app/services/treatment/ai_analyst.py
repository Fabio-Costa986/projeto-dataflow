"""
Análise inteligente de dados via Claude API.
Detecta padrões, gera sugestões contextuais e explica problemas em linguagem natural.
"""
import json
import polars as pl
import anthropic
from typing import Any

from app.core.config import settings
from app.core.logging import get_logger
from .outlier import OutlierResult

logger = get_logger("treatment.ai")


SYSTEM_PROMPT = """Você é um especialista em qualidade de dados e engenharia de dados.
Analise os dados fornecidos e retorne APENAS JSON válido no formato especificado.
Seja objetivo, prático e focado em ações concretas.
Responda sempre em português brasileiro."""

ANALYSIS_PROMPT = """Analise os dados abaixo e retorne um JSON com este formato exato:
{
  "quality_score": <número 0-100>,
  "summary": "<resumo geral em 2-3 frases>",
  "critical_issues": [
    {"issue": "<descrição>", "impact": "high|medium|low", "column": "<nome ou null>"}
  ],
  "suggestions": [
    {
      "type": "fill_null|remove_outlier|fix_type|normalize|deduplicate|custom",
      "title": "<título curto>",
      "description": "<explicação clara>",
      "column": "<nome da coluna ou null para global>",
      "correction_code": "<código polars Python ou null>",
      "confidence": <0.0 a 1.0>,
      "rows_affected": <estimativa>
    }
  ],
  "data_patterns": ["<padrão observado>"],
  "warehouse_readiness": "<comentário sobre preparo para data warehouse>"
}

ESTATÍSTICAS DO DATASET:
{stats}

OUTLIERS DETECTADOS:
{outliers}

AMOSTRA DOS DADOS (primeiras 20 linhas):
{sample}
"""


class AIAnalyst:

    def __init__(self):
        self.client = anthropic.Anthropic(api_key=settings.ANTHROPIC_API_KEY)

    async def analyze(
        self,
        df: pl.DataFrame,
        schema: dict,
        outliers: list[OutlierResult],
    ) -> dict[str, Any]:
        """Envia contexto para Claude e retorna análise estruturada."""

        stats_text = self._build_stats_text(schema)
        outliers_text = self._build_outliers_text(outliers)
        sample_text = df.head(20).write_csv()

        prompt = ANALYSIS_PROMPT.format(
            stats=stats_text,
            outliers=outliers_text,
            sample=sample_text[:8000],  # limita tamanho do sample
        )

        logger.info("ai_analysis_start", rows=len(df), outliers=len(outliers))

        message = self.client.messages.create(
            model=settings.ANTHROPIC_MODEL,
            max_tokens=settings.AI_MAX_TOKENS,
            system=SYSTEM_PROMPT,
            messages=[{"role": "user", "content": prompt}],
        )

        raw_response = message.content[0].text
        result = self._parse_response(raw_response)

        logger.info("ai_analysis_complete", quality_score=result.get("quality_score"), suggestions=len(result.get("suggestions", [])))
        return result

    async def explain_outlier(self, column: str, value: Any, context: dict) -> str:
        """Explica em linguagem natural por que um valor é outlier."""
        prompt = f"""Um valor de '{value}' na coluna '{column}' foi detectado como outlier.
Contexto da coluna: {json.dumps(context, ensure_ascii=False)}
Explique em 2-3 frases por que este valor é anômalo e o que pode ter causado isso."""

        message = self.client.messages.create(
            model=settings.ANTHROPIC_MODEL,
            max_tokens=500,
            messages=[{"role": "user", "content": prompt}],
        )
        return message.content[0].text

    async def suggest_correction(self, issue: str, column: str, sample_values: list) -> dict:
        """Gera sugestão de correção para um problema específico."""
        prompt = f"""Problema detectado na coluna '{column}': {issue}
Exemplos de valores: {sample_values[:10]}
Gere uma correção em código Polars Python. Retorne JSON:
{{"code": "<código>", "explanation": "<explicação>", "confidence": <0.0-1.0>}}"""

        message = self.client.messages.create(
            model=settings.ANTHROPIC_MODEL,
            max_tokens=1000,
            messages=[{"role": "user", "content": prompt}],
        )
        return self._parse_response(message.content[0].text)

    def _build_stats_text(self, schema: dict) -> str:
        lines = [f"Total de linhas: {schema.get('total_rows', '?')}", f"Total de colunas: {schema.get('total_columns', '?')}", ""]
        for col in schema.get("columns", []):
            line = (
                f"  [{col['name']}] tipo={col['dtype']} | "
                f"nulos={col['null_pct']}% | únicos={col['unique_count']}"
            )
            if "mean" in col:
                line += f" | média={col['mean']} | std={col['std']} | min={col['min']} | max={col['max']}"
            lines.append(line)
        return "\n".join(lines)

    def _build_outliers_text(self, outliers: list[OutlierResult]) -> str:
        if not outliers:
            return "Nenhum outlier detectado."
        lines = [f"Total: {len(outliers)} outliers"]
        by_col: dict[str, list] = {}
        for o in outliers[:50]:  # limita para não estourar contexto
            by_col.setdefault(o.column, []).append(f"linha {o.row_index}: {o.value} (score={o.score}, método={o.method})")
        for col, items in by_col.items():
            lines.append(f"  {col}: {'; '.join(items[:5])}")
        return "\n".join(lines)

    def _parse_response(self, text: str) -> dict:
        # Extrai JSON mesmo se vier dentro de markdown ```json ... ```
        import re
        match = re.search(r"```(?:json)?\s*([\s\S]*?)```", text)
        json_text = match.group(1) if match else text
        try:
            return json.loads(json_text.strip())
        except json.JSONDecodeError:
            logger.warning("ai_response_parse_error", raw=text[:200])
            return {"quality_score": None, "summary": text[:500], "suggestions": [], "critical_issues": []}
