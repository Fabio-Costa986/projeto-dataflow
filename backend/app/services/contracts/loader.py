"""Loader para arquivos .contract.yml — mesmo padrão do RulesLoader."""
from __future__ import annotations
import yaml
import hashlib
import json
from pathlib import Path
from typing import Any
from pydantic import ValidationError
from .definition import ContractDefinition


class ContractValidationError(Exception):
    def __init__(self, errors: list[dict]):
        self.errors = errors
        super().__init__(f"Contract inválido: {len(errors)} erro(s)")


class ContractLoader:

    def from_file(self, path: str | Path) -> ContractDefinition:
        path = Path(path)
        if not path.exists():
            raise FileNotFoundError(f"Contract file não encontrado: {path}")
        return self.from_yaml(path.read_text(encoding="utf-8"))

    def from_yaml(self, yaml_str: str) -> ContractDefinition:
        try:
            data = yaml.safe_load(yaml_str)
        except yaml.YAMLError as e:
            raise ContractValidationError([{"loc": "yaml", "msg": str(e)}])
        return self.from_dict(data)

    def from_dict(self, data: dict[str, Any]) -> ContractDefinition:
        try:
            return ContractDefinition.model_validate(data)
        except ValidationError as e:
            errors = [{"loc": " -> ".join(str(l) for l in err["loc"]), "msg": err["msg"]} for err in e.errors()]
            raise ContractValidationError(errors)

    def to_yaml(self, contract: ContractDefinition) -> str:
        data = contract.model_dump(exclude_none=True)
        return yaml.dump(data, allow_unicode=True, default_flow_style=False, sort_keys=False)

    def compute_hash(self, contract: ContractDefinition) -> str:
        canonical = json.dumps(contract.model_dump(exclude_none=True), sort_keys=True, ensure_ascii=False)
        return hashlib.sha256(canonical.encode()).hexdigest()[:16]
