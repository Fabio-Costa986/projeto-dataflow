"""
Orquestra todo o fluxo de tratamento: rules → outliers → normalização → IA → relatório.
Ordem de execução:
  1. Rules Engine (se rules_id informado) — regras explícitas do engenheiro
  2. Normalização automática — fallback para o que não foi coberto pelas rules
  3. Detecção de outliers
  4. Análise IA (Claude) — insights + sugestões
"""
import uuid
import polars as pl
import xxhash
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy import select

from app.core.logging import get_logger, PerformanceLogger
from app.models.treatment import TreatmentReport, OutlierRecord, AISuggestion, SuggestionStatus
from app.models.job import Job, JobStatus
from app.models.rules import RulesRegistry, RulesStatus, RulesApplication
from app.services.rules.loader import RulesLoader
from app.services.rules.executor import RulesExecutor
from .outlier import OutlierDetector, OutlierResult
from .normalizer import DataNormalizer
from .ai_analyst import AIAnalyst

logger = get_logger("treatment.service")
_rules_loader = RulesLoader()
_rules_executor = RulesExecutor()


class TreatmentService:

    def __init__(self, db: AsyncSession):
        self.db = db
        self.outlier_detector = OutlierDetector()
        self.normalizer = DataNormalizer()
        self.ai_analyst = AIAnalyst()

    async def run(
        self,
        job: Job,
        df_raw: pl.DataFrame,
        schema: dict,
        config: dict | None = None,
        rules_id: uuid.UUID | None = None,
        dataset: str | None = None,
    ) -> tuple[pl.DataFrame, TreatmentReport]:
        """
        Executa o pipeline completo de tratamento.
        Se rules_id ou dataset for informado, aplica Rules Engine antes da normalização automática.
        Retorna o DataFrame tratado e o relatório persistido.
        """
        cfg = config or {}
        df_working = df_raw.clone()
        rules_report = None

        with PerformanceLogger("treatment_run", {"job_id": str(job.id)}):

            # 0. Rules Engine (se configurado)
            registry = await self._resolve_rules(rules_id, dataset)
            if registry:
                rules_def = _rules_loader.from_dict(registry.rules_json)
                df_working, rules_report = _rules_executor.apply(df_working, rules_def)

                # Persiste aplicação das rules
                app_record = RulesApplication(
                    rules_id=registry.id,
                    job_id=job.id,
                    dataset=registry.dataset,
                    rows_input=rules_report.rows_input,
                    rows_output=rules_report.rows_output,
                    quality_score_before=rules_report.quality_score_before,
                    quality_score_after=rules_report.quality_score_after,
                    changes_count=len(rules_report.changes),
                    alerts_fired=len(rules_report.alerts_fired),
                    duration_ms=rules_report.total_duration_ms,
                    report_json={"changes": [{"rule": c.rule_type, "col": c.column, "rows": c.rows_affected} for c in rules_report.changes]},
                    changes_summary=[{"rule": c.rule_type, "column": c.column, "rows": c.rows_affected, "desc": c.description} for c in rules_report.changes],
                    success=True,
                )
                self.db.add(app_record)
                registry.times_applied += 1
                registry.last_quality_score = rules_report.quality_score_after
                logger.info("rules_engine_applied", dataset=registry.dataset, version=registry.version, changes=len(rules_report.changes))

            # 1. Detectar outliers (nos dados já processados pelas rules)
            outliers = self.outlier_detector.detect_all(df_working)
            logger.info("outliers_found", count=len(outliers))

            # 2. Normalização automática (complementar às rules, não duplica)
            norm_result = self.normalizer.normalize(df_working, cfg.get("normalization"))
            df_normalized = norm_result.df

            # 3. Análise IA
            ai_result: dict = {}
            if cfg.get("enable_ai", True) and len(df_working) <= 50000:
                try:
                    from app.services.ingestion.reader import SchemaInferrer
                    schema_after = SchemaInferrer.infer(df_normalized)
                    ai_result = await self.ai_analyst.analyze(df_normalized, schema_after, outliers)
                except Exception as e:
                    logger.warning("ai_analysis_failed", error=str(e))

            # 4. Quality score final
            quality_score = self._compute_quality_score(df_normalized, outliers, ai_result)

            # 5. Persiste relatório
            report = await self._save_report(
                job=job,
                df_raw=df_raw,
                df_treated=df_normalized,
                schema=schema,
                outliers=outliers,
                normalization_changes=norm_result.changes,
                rules_changes=[
                    {"rule": c.rule_type, "column": c.column, "rows": c.rows_affected, "desc": c.description}
                    for c in rules_report.changes
                ] if rules_report else [],
                ai_result=ai_result,
                quality_score=quality_score,
            )

        return df_normalized, report

    async def _resolve_rules(
        self, rules_id: uuid.UUID | None, dataset: str | None
    ) -> RulesRegistry | None:
        """Resolve qual RulesRegistry usar: por ID explícito ou pelo ACTIVE do dataset."""
        if rules_id:
            result = await self.db.execute(
                select(RulesRegistry).where(RulesRegistry.id == rules_id)
            )
            return result.scalar_one_or_none()
        if dataset:
            result = await self.db.execute(
                select(RulesRegistry).where(
                    RulesRegistry.dataset == dataset,
                    RulesRegistry.status == RulesStatus.ACTIVE,
                )
            )
            return result.scalar_one_or_none()
        return None

    async def apply_suggestion(
        self,
        suggestion: AISuggestion,
        df: pl.DataFrame,
    ) -> pl.DataFrame:
        """Aplica uma sugestão aprovada ao DataFrame usando exec do código gerado."""
        if not suggestion.correction_code:
            return df
        local_ns: dict = {"df": df, "pl": pl}
        try:
            exec(suggestion.correction_code, {"__builtins__": {"len": len, "str": str, "int": int, "float": float}}, local_ns)  # noqa: S102
            result_df: pl.DataFrame = local_ns["df"]
            suggestion.status = SuggestionStatus.APPLIED
            await self.db.flush()
            logger.info("suggestion_applied", suggestion_id=str(suggestion.id))
            return result_df
        except Exception as e:
            logger.error("suggestion_apply_failed", suggestion_id=str(suggestion.id), error=str(e))
            raise ValueError(f"Erro ao aplicar correção: {e}") from e

    def compute_data_hash(self, df: pl.DataFrame) -> str:
        csv_bytes = df.write_csv().encode()
        return xxhash.xxh64(csv_bytes).hexdigest()

    def _compute_quality_score(self, df: pl.DataFrame, outliers: list, ai_result: dict) -> float:
        if not len(df):
            return 0.0
        total_cells = len(df) * len(df.columns)

        # Penalidades
        null_pct = sum(df[c].null_count() for c in df.columns) / max(total_cells, 1)
        outlier_pct = len(outliers) / max(len(df), 1)
        ai_score = ai_result.get("quality_score")

        base_score = 100 - (null_pct * 40) - (outlier_pct * 20)
        if ai_score is not None:
            base_score = (base_score + float(ai_score)) / 2

        return round(max(0.0, min(100.0, base_score)), 1)

    async def _save_report(
        self,
        job: Job,
        df_raw: pl.DataFrame,
        df_treated: pl.DataFrame,
        schema: dict,
        outliers: list[OutlierResult],
        normalization_changes: list[dict],
        rules_changes: list[dict],
        ai_result: dict,
        quality_score: float,
    ) -> TreatmentReport:
        null_total = sum(df_treated[c].null_count() for c in df_treated.columns)
        dupes = len(df_treated) - df_treated.n_unique()

        report = TreatmentReport(
            job_id=job.id,
            total_rows=len(df_treated),
            total_columns=len(df_treated.columns),
            outliers_found=len(outliers),
            nulls_found=null_total,
            duplicates_found=max(0, dupes),
            quality_score=quality_score,
            column_stats={col["name"]: col for col in schema.get("columns", [])},
            ai_analysis=ai_result.get("summary"),
            ai_model_used=settings_model() if ai_result else None,
        )
        self.db.add(report)
        await self.db.flush()

        # Persiste outliers
        for o in outliers:
            self.db.add(OutlierRecord(
                report_id=report.id,
                column_name=o.column,
                row_index=o.row_index,
                original_value=str(o.value) if o.value is not None else None,
                detection_method=o.method,
                score=o.score,
            ))

        # Persiste sugestões da IA
        for sug in ai_result.get("suggestions", []):
            self.db.add(AISuggestion(
                report_id=report.id,
                suggestion_type=sug.get("type", "custom"),
                column_name=sug.get("column"),
                title=sug.get("title", ""),
                description=sug.get("description", ""),
                correction_code=sug.get("correction_code"),
                confidence=sug.get("confidence"),
                rows_affected=sug.get("rows_affected"),
            ))

        await self.db.commit()
        return report


def settings_model() -> str:
    from app.core.config import settings
    return settings.ANTHROPIC_MODEL
