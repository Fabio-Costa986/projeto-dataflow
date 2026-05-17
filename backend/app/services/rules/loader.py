"""
Carrega, valida e versiona arquivos .rules.yml.
Suporta: arquivo local, string YAML, dict, e herança entre rules.
"""
from __future__ import annotations
import yaml
import hashlib
import json
from pathlib import Path
from typing import Any

from pydantic import ValidationError
from .definition import RulesDefinition


class RulesValidationError(Exception):
    def __init__(self, errors: list[dict]):
        self.errors = errors
        super().__init__(f"Rules inválidas: {len(errors)} erro(s)")


class RulesLoader:

    def from_file(self, path: str | Path) -> RulesDefinition:
        """Carrega um arquivo .rules.yml do disco."""
        path = Path(path)
        if not path.exists():
            raise FileNotFoundError(f"Rules file não encontrado: {path}")
        raw = path.read_text(encoding="utf-8")
        return self.from_yaml(raw)

    def from_yaml(self, yaml_str: str) -> RulesDefinition:
        """Parseia uma string YAML e retorna RulesDefinition validada."""
        try:
            data = yaml.safe_load(yaml_str)
        except yaml.YAMLError as e:
            raise RulesValidationError([{"loc": ["yaml"], "msg": str(e)}])
        return self.from_dict(data)

    def from_dict(self, data: dict[str, Any]) -> RulesDefinition:
        """Converte dict para RulesDefinition com validação Pydantic."""
        try:
            return RulesDefinition.model_validate(data)
        except ValidationError as e:
            errors = [
                {"loc": " -> ".join(str(l) for l in err["loc"]), "msg": err["msg"]}
                for err in e.errors()
            ]
            raise RulesValidationError(errors)

    def to_yaml(self, rules: RulesDefinition) -> str:
        """Serializa RulesDefinition para YAML legível."""
        data = rules.model_dump(exclude_none=True, by_alias=True)
        return yaml.dump(data, allow_unicode=True, default_flow_style=False, sort_keys=False)

    def compute_hash(self, rules: RulesDefinition) -> str:
        """Hash determinístico do conteúdo das regras — usado para versioning."""
        canonical = json.dumps(
            rules.model_dump(exclude_none=True, by_alias=True),
            sort_keys=True,
            ensure_ascii=False,
        )
        return hashlib.sha256(canonical.encode()).hexdigest()[:16]

    def resolve_inheritance(
        self,
        child: RulesDefinition,
        parent: RulesDefinition,
    ) -> RulesDefinition:
        """
        Aplica herança: pai define base, filho sobrescreve/adiciona.
        Regras de coluna são merged por coluna individualmente.
        """
        parent_data = parent.model_dump(exclude_none=True, by_alias=True)
        child_data = child.model_dump(exclude_none=True, by_alias=True)

        # Merge colunas: pai primeiro, filho sobrescreve
        merged_cols = {**parent_data.get("columns", {}), **child_data.get("columns", {})}

        # Custom rules: concatena (pai primeiro, depois filho)
        parent_custom = parent_data.get("custom_rules", [])
        child_custom = child_data.get("custom_rules", [])
        merged_custom = parent_custom + [
            r for r in child_custom
            if r["name"] not in {p["name"] for p in parent_custom}
        ]

        # Alerts: concatena todos
        merged_alerts = parent_data.get("alerts", []) + child_data.get("alerts", [])

        # Global: filho tem precedência
        merged_global = {**parent_data.get("global", {}), **child_data.get("global", {})}

        merged = {
            **parent_data,
            **child_data,
            "columns": merged_cols,
            "custom_rules": merged_custom,
            "alerts": merged_alerts,
            "global": merged_global,
        }
        merged.pop("extends", None)
        return self.from_dict(merged)

    def validate_against_schema(self, rules: RulesDefinition, df_columns: list[str]) -> list[dict]:
        """
        Valida se as colunas referenciadas nas regras existem no DataFrame.
        Retorna lista de warnings (não bloqueia execução).
        """
        warnings = []
        for col_name in rules.columns:
            if col_name not in df_columns:
                warnings.append({
                    "type": "column_not_found",
                    "column": col_name,
                    "message": f"Coluna '{col_name}' definida nas regras não existe no dataset",
                })
        for alert in rules.alerts:
            if alert.column and alert.column not in df_columns:
                warnings.append({
                    "type": "alert_column_not_found",
                    "column": alert.column,
                    "message": f"Alerta referencia coluna '{alert.column}' que não existe",
                })
        return warnings
