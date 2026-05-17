"""
StageExecutor — executa cada tipo de stage do Workflow Engine.

Cada método retorna um dict com:
  - context_update: dict  — atualizações no contexto de execução
  - next: str | None      — override do próximo stage (só para gateway)
  - ...campos específicos do stage
"""
from __future__ import annotations
from typing import Any

from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy import select

from app.core.logging import get_logger
from app.models.workflow import WorkflowRun
from .definition import StageDefinition, StageType

logger = get_logger("workflow.stages")

# Context variables disponíveis em expressões de gateway
_SAFE_BUILTINS = {
    "abs": abs, "min": min, "max": max, "round": round,
    "int": int, "float": float, "bool": bool, "str": str,
    "len": len, "sum": sum, "any": any, "all": all,
}


class StageExecutor:

    async def execute(
        self,
        stage: StageDefinition,
        context: dict,
        run: WorkflowRun,
        db: AsyncSession,
    ) -> dict:
        handlers = {
            StageType.INGEST: self._ingest,
            StageType.VALIDATE: self._validate,
            StageType.RULES: self._rules,
            StageType.AI_ANALYSIS: self._ai_analysis,
            StageType.GATEWAY: self._gateway,
            StageType.HUMAN_TASK: self._human_task,
            StageType.EXPORT: self._export,
            StageType.NOTIFY: self._notify,
            StageType.ARCHIVE: self._archive,
        }
        handler = handlers.get(stage.type)
        if not handler:
            raise ValueError(f"Tipo de stage desconhecido: {stage.type}")
        return await handler(stage, context, run, db)

    # ──────────────────────────────────────────────────────────────
    # INGEST
    # ──────────────────────────────────────────────────────────────

    async def _ingest(self, stage: StageDefinition, ctx: dict, run: WorkflowRun, db: AsyncSession) -> dict:
        """Confirma que o job já tem dados ingeridos no contexto."""
        from app.models.job import Job
        result = await db.execute(select(Job).where(Job.id == run.job_id))
        job = result.scalar_one_or_none()
        if not job or not job.processed_file_path:
            raise ValueError("Job não encontrado ou sem dados processados")

        return {
            "context_update": {
                "parquet_path": job.processed_file_path,
                "row_count": job.total_rows or 0,
                "dataset": run.dataset or ctx.get("dataset", ""),
                "job_id": str(run.job_id),
            }
        }

    # ──────────────────────────────────────────────────────────────
    # VALIDATE (Contract)
    # ──────────────────────────────────────────────────────────────

    async def _validate(self, stage: StageDefinition, ctx: dict, run: WorkflowRun, db: AsyncSession) -> dict:
        from app.models.contracts import DataContract, ContractStatus, SchemaSnapshot, ContractValidation
        from app.services.contracts.loader import ContractLoader
        from app.services.contracts.validator import ContractValidator
        from app.services.contracts.evolution import SchemaEvolutionDetector
        from app.services.ingestion.storage import StorageService
        import xxhash, json

        dataset = stage.dataset or ctx.get("dataset", "")
        parquet_path = ctx.get("parquet_path")
        if not parquet_path:
            raise ValueError("parquet_path não encontrado no contexto")

        result = await db.execute(
            select(DataContract).where(
                DataContract.dataset == dataset,
                DataContract.status == ContractStatus.ACTIVE,
            )
        )
        contract_record = result.scalar_one_or_none()
        if not contract_record:
            logger.warning("no_contract_found", dataset=dataset)
            return {"context_update": {"contract_passed": True, "has_block_violations": False}}

        storage = StorageService()
        df = storage.load_parquet(parquet_path)

        loader = ContractLoader()
        validator = ContractValidator()
        detector = SchemaEvolutionDetector()

        contract_def = loader.from_dict(contract_record.contract_json)
        current_snapshot = detector.capture_snapshot(df)
        snap_hash = xxhash.xxh64(json.dumps(current_snapshot, default=str).encode()).hexdigest()[:16]

        prev_result = await db.execute(
            select(SchemaSnapshot).where(SchemaSnapshot.dataset == dataset)
            .order_by(SchemaSnapshot.created_at.desc()).limit(1)
        )
        prev_snap = prev_result.scalar_one_or_none()

        evolution_diff = None
        has_breaking = False
        if prev_snap:
            evo = detector.detect_evolution(prev_snap.schema_json, current_snapshot, contract_def, dataset)
            evolution_diff = evo.to_dict()
            has_breaking = evo.has_breaking_changes

        validation_result = validator.validate(df, contract_def)

        snap = SchemaSnapshot(
            contract_id=contract_record.id, dataset=dataset, job_id=run.job_id,
            schema_json=current_snapshot, schema_hash=snap_hash,
            row_count=len(df), column_count=len(df.columns),
            previous_snapshot_id=prev_snap.id if prev_snap else None,
            evolution_diff=evolution_diff, has_breaking_changes=has_breaking,
        )
        db.add(snap)

        q = validation_result.quality
        val_record = ContractValidation(
            contract_id=contract_record.id, job_id=run.job_id, dataset=dataset,
            snapshot_id=snap.id, passed=validation_result.passed, blocked=validation_result.blocked,
            completeness_pct=q.completeness_pct if q else None,
            validity_pct=q.validity_pct if q else None,
            uniqueness_pct=q.uniqueness_pct if q else None,
            consistency_score=q.consistency_score if q else None,
            timeliness_hours=q.timeliness_hours if q else None,
            total_violations=len(validation_result.violations),
            block_violations=validation_result.block_count,
            warn_violations=validation_result.warn_count,
            flag_violations=validation_result.flag_count,
            violations=[v.to_dict() for v in validation_result.violations],
            schema_evolution=evolution_diff,
        )
        db.add(val_record)
        contract_record.times_validated += 1
        contract_record.last_validation_passed = validation_result.passed
        await db.flush()

        update = {
            "contract_passed": validation_result.passed,
            "has_block_violations": validation_result.blocked,
            "has_warn_violations": validation_result.warn_count > 0,
            "total_violations": len(validation_result.violations),
            "block_violations": validation_result.block_count,
            "warn_violations": validation_result.warn_count,
            "has_breaking_schema": has_breaking,
            "violations_detail": [v.to_dict() for v in validation_result.violations[:20]],
        }
        if q:
            update.update({
                "quality_score": q.overall_score,
                "completeness_pct": q.completeness_pct,
                "validity_pct": q.validity_pct,
                "uniqueness_pct": q.uniqueness_pct,
                "consistency_score": q.consistency_score,
                "row_count": q.row_count,
            })

        # Se BLOCK e o stage define on_block, sinaliza override do próximo
        output: dict = {"context_update": update}
        if validation_result.blocked and stage.on_block:
            output["next"] = stage.on_block

        return output

    # ──────────────────────────────────────────────────────────────
    # RULES
    # ──────────────────────────────────────────────────────────────

    async def _rules(self, stage: StageDefinition, ctx: dict, run: WorkflowRun, db: AsyncSession) -> dict:
        from app.models.rules import RulesRegistry, RulesStatus
        from app.services.rules.loader import RulesLoader
        from app.services.rules.executor import RulesExecutor
        from app.services.ingestion.storage import StorageService
        import uuid

        parquet_path = ctx.get("parquet_path")
        if not parquet_path:
            raise ValueError("parquet_path não encontrado no contexto")

        storage = StorageService()
        df = storage.load_parquet(parquet_path)

        loader = RulesLoader()
        executor = RulesExecutor()

        # Resolve rules por ID ou dataset
        rules_record = None
        if stage.rules_id:
            result = await db.execute(
                select(RulesRegistry).where(RulesRegistry.id == uuid.UUID(stage.rules_id))
            )
            rules_record = result.scalar_one_or_none()
        elif stage.dataset or ctx.get("dataset"):
            dataset = stage.dataset or ctx["dataset"]
            result = await db.execute(
                select(RulesRegistry).where(
                    RulesRegistry.dataset == dataset,
                    RulesRegistry.status == RulesStatus.ACTIVE,
                )
            )
            rules_record = result.scalar_one_or_none()

        if not rules_record:
            logger.warning("no_rules_found", stage=stage.name)
            return {"context_update": {}}

        rules_def = loader.from_dict(rules_record.rules_json)
        df_out, report = executor.execute(df, rules_def)

        new_path = storage.upload_parquet(df_out, run.job_id, stage=f"rules_{stage.name}")

        return {
            "context_update": {
                "parquet_path": new_path,
                "row_count_output": len(df_out),
                "rules_changes": len(report.changes),
                "rules_alerts": [a for a in report.alerts_fired],
            }
        }

    # ──────────────────────────────────────────────────────────────
    # AI_ANALYSIS
    # ──────────────────────────────────────────────────────────────

    async def _ai_analysis(self, stage: StageDefinition, ctx: dict, run: WorkflowRun, db: AsyncSession) -> dict:
        from app.services.ingestion.storage import StorageService
        from app.services.treatment.ai_analyst import AIAnalyst
        from app.models.treatment import AISuggestion, SuggestionStatus

        parquet_path = ctx.get("parquet_path")
        if not parquet_path:
            raise ValueError("parquet_path não encontrado no contexto")

        storage = StorageService()
        df = storage.load_parquet(parquet_path)

        analyst = AIAnalyst()
        ai_result = await analyst.analyze(df, dataset_name=run.dataset or "")

        auto_applied = 0
        pending_review = 0
        low_confidence = 0

        for suggestion in (ai_result.suggestions or []):
            confidence = suggestion.get("confidence", 0)
            suggestion_record = AISuggestion(
                job_id=run.job_id,
                suggestion_type=suggestion.get("type", "correction"),
                column_name=suggestion.get("column"),
                title=suggestion.get("title", ""),
                description=suggestion.get("description", ""),
                correction_code=suggestion.get("code", ""),
                confidence=confidence,
                rows_affected=suggestion.get("rows_affected", 0),
                before_sample=suggestion.get("before_sample"),
                after_sample=suggestion.get("after_sample"),
            )

            if confidence >= stage.auto_apply_threshold:
                suggestion_record.status = SuggestionStatus.APPROVED
                auto_applied += 1
            elif confidence >= stage.confidence_threshold:
                suggestion_record.status = SuggestionStatus.PENDING
                pending_review += 1
            else:
                suggestion_record.status = SuggestionStatus.PENDING
                pending_review += 1
                low_confidence += 1

            db.add(suggestion_record)

        await db.flush()

        return {
            "context_update": {
                "ai_suggestions_total": len(ai_result.suggestions or []),
                "ai_suggestions_auto": auto_applied,
                "ai_suggestions_pending": pending_review,
                "ai_suggestions_low_confidence": low_confidence,
                "ai_quality_score": ai_result.quality_score,
                "ai_critical_issues": ai_result.critical_issues,
            }
        }

    # ──────────────────────────────────────────────────────────────
    # GATEWAY
    # ──────────────────────────────────────────────────────────────

    async def _gateway(self, stage: StageDefinition, ctx: dict, run: WorkflowRun, db: AsyncSession) -> dict:
        """
        Avalia a expressão de condição com o contexto atual.
        Retorna next = on_true ou on_false conforme resultado.
        """
        try:
            result = bool(eval(  # noqa: S307
                stage.condition,
                {"__builtins__": _SAFE_BUILTINS},
                dict(ctx),  # variáveis do contexto como locais
            ))
        except Exception as e:
            raise ValueError(f"Erro ao avaliar condição do gateway '{stage.name}': {e}")

        next_stage = stage.on_true if result else stage.on_false
        logger.info(
            "gateway_evaluated",
            stage=stage.name,
            condition=stage.condition,
            result=result,
            next=next_stage,
        )
        return {
            "context_update": {},
            "next": next_stage,
            "condition_result": result,
            "condition_expr": stage.condition,
        }

    # ──────────────────────────────────────────────────────────────
    # HUMAN_TASK
    # ──────────────────────────────────────────────────────────────

    async def _human_task(self, stage: StageDefinition, ctx: dict, run: WorkflowRun, db: AsyncSession) -> dict:
        """
        Sinaliza que o workflow deve pausar para revisão humana.
        O engine cria o HumanTask e pausa o loop.
        pending_stage: próximo stage a executar quando aprovado.
        """
        return {
            "context_update": {},
            "pending_stage": stage.on_approve,    # será retomado após aprovação
            "reject_stage": stage.on_reject,
            "timeout_stage": stage.on_timeout,
        }

    # ──────────────────────────────────────────────────────────────
    # EXPORT
    # ──────────────────────────────────────────────────────────────

    async def _export(self, stage: StageDefinition, ctx: dict, run: WorkflowRun, db: AsyncSession) -> dict:
        from app.services.ingestion.storage import StorageService
        from app.models.job import Job
        from sqlalchemy import update as sa_update

        parquet_path = ctx.get("parquet_path")
        if not parquet_path:
            raise ValueError("parquet_path não encontrado no contexto")

        storage = StorageService()
        df = storage.load_parquet(parquet_path)

        output_info: dict = {"destination": stage.destination}

        if stage.destination in ("silver", "gold"):
            new_path = storage.upload_parquet(df, run.job_id, stage=stage.destination)
            output_info["path"] = new_path
            output_info["rows"] = len(df)

            # Atualiza o job com o caminho final
            await db.execute(
                sa_update(Job).where(Job.id == run.job_id).values(processed_file_path=new_path)
            )

        elif stage.destination == "parquet":
            new_path = storage.upload_parquet(df, run.job_id, stage="export")
            output_info["path"] = new_path

        elif stage.destination == "warehouse" and stage.table:
            from app.services.pipeline.warehouse_exporter import WarehouseExporter
            exporter = WarehouseExporter()
            wtype = stage.warehouse_type or "postgresql"
            await exporter.export(df, stage.table, wtype, stage.config)
            output_info["table"] = stage.table
            output_info["warehouse"] = wtype

        return {
            "context_update": {
                "export_destination": stage.destination,
                "row_count_output": len(df),
            },
            **output_info,
        }

    # ──────────────────────────────────────────────────────────────
    # NOTIFY
    # ──────────────────────────────────────────────────────────────

    async def _notify(self, stage: StageDefinition, ctx: dict, run: WorkflowRun, db: AsyncSession) -> dict:
        message = (stage.message or "Workflow {workflow} concluído")
        message = message.format(
            workflow=run.workflow_id,
            dataset=run.dataset or "",
            quality_score=ctx.get("quality_score", "?"),
            row_count=ctx.get("row_count", "?"),
            stage=stage.name,
        )

        if stage.channel == "log":
            logger.info("workflow_notification", stage=stage.name, message=message)

        elif stage.channel == "webhook" and stage.webhook_url:
            import httpx
            try:
                async with httpx.AsyncClient(timeout=10) as client:
                    await client.post(stage.webhook_url, json={
                        "workflow_run_id": str(run.id),
                        "dataset": run.dataset,
                        "status": run.status.value,
                        "message": message,
                        "context": {k: ctx.get(k) for k in [
                            "quality_score", "row_count", "block_violations",
                            "ai_suggestions_pending", "has_breaking_schema",
                        ]},
                    })
            except Exception as e:
                logger.warning("webhook_failed", url=stage.webhook_url, error=str(e))

        elif stage.channel == "email":
            logger.info("workflow_email_notify", to=stage.email_to, message=message)

        return {"context_update": {}, "message_sent": message}

    # ──────────────────────────────────────────────────────────────
    # ARCHIVE
    # ──────────────────────────────────────────────────────────────

    async def _archive(self, stage: StageDefinition, ctx: dict, run: WorkflowRun, db: AsyncSession) -> dict:
        from app.models.job import Job, JobStatus
        from sqlalchemy import update as sa_update

        reason = stage.archive_reason or "Arquivado pelo workflow"
        logger.info("workflow_archive", run_id=str(run.id), reason=reason)

        if run.job_id:
            await db.execute(
                sa_update(Job).where(Job.id == run.job_id)
                .values(status=JobStatus.FAILED, error_message=reason)
            )

        return {
            "context_update": {"archived": True, "archive_reason": reason},
            "failed": True,
        }
