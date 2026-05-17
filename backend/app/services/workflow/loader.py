"""Loader para arquivos .workflow.yml — mesmo padrão do ContractLoader."""
from __future__ import annotations
import yaml
import hashlib
import json
from pathlib import Path
from typing import Any
from pydantic import ValidationError
from .definition import WorkflowDefinition


class WorkflowValidationError(Exception):
    def __init__(self, errors: list[dict]):
        self.errors = errors
        super().__init__(f"Workflow inválido: {len(errors)} erro(s)")


class WorkflowLoader:

    def from_file(self, path: str | Path) -> WorkflowDefinition:
        path = Path(path)
        if not path.exists():
            raise FileNotFoundError(f"Workflow file não encontrado: {path}")
        return self.from_yaml(path.read_text(encoding="utf-8"))

    def from_yaml(self, yaml_str: str) -> WorkflowDefinition:
        try:
            data = yaml.safe_load(yaml_str)
        except yaml.YAMLError as e:
            raise WorkflowValidationError([{"loc": "yaml", "msg": str(e)}])
        return self.from_dict(data)

    def from_dict(self, data: dict[str, Any]) -> WorkflowDefinition:
        try:
            return WorkflowDefinition.model_validate(data)
        except ValidationError as e:
            errors = [
                {"loc": " -> ".join(str(l) for l in err["loc"]), "msg": err["msg"]}
                for err in e.errors()
            ]
            raise WorkflowValidationError(errors)

    def to_yaml(self, workflow: WorkflowDefinition) -> str:
        data = workflow.model_dump(exclude_none=True)
        return yaml.dump(data, allow_unicode=True, default_flow_style=False, sort_keys=False)

    def compute_hash(self, workflow: WorkflowDefinition) -> str:
        canonical = json.dumps(workflow.model_dump(exclude_none=True), sort_keys=True, ensure_ascii=False)
        return hashlib.sha256(canonical.encode()).hexdigest()[:16]
