from fastapi import APIRouter
from .endpoints import ingestion, treatment, pipeline, observability, jobs, rules, contracts, workflows

api_router = APIRouter()
api_router.include_router(jobs.router)
api_router.include_router(ingestion.router)
api_router.include_router(treatment.router)
api_router.include_router(pipeline.router)
api_router.include_router(observability.router)
api_router.include_router(rules.router)
api_router.include_router(contracts.router)
api_router.include_router(workflows.router)
