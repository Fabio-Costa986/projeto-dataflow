"""
DataFlow CLI — interface de linha de comando para engenheiros.

Uso:
  dataflow ingest  <arquivo>          — ingere um arquivo local
  dataflow rules   validate <yaml>    — valida um .rules.yml
  dataflow rules   apply   <yaml>     — aplica rules a um job
  dataflow rules   diff    <v1> <v2>  — diff entre duas versões
  dataflow run     <dataset>          — roda pipeline completo
  dataflow validate <job_id>          — valida qualidade de um job
  dataflow status  <job_id>           — status de um job
  dataflow quality <dataset> --days N — tendência de qualidade
"""
import sys
import json
import asyncio
from pathlib import Path

import typer
from rich.console import Console
from rich.table import Table
from rich.panel import Panel
from rich.syntax import Syntax
from rich import print as rprint
import httpx

app = typer.Typer(
    name="dataflow",
    help="DataFlow Platform CLI — Engenharia de Dados Inteligente",
    add_completion=True,
    rich_markup_mode="rich",
)
rules_app = typer.Typer(help="Gerenciar rules de tratamento")
contract_app = typer.Typer(help="Gerenciar data contracts e schema evolution")
workflow_app = typer.Typer(help="Workflow Engine — pipelines de qualidade de dados")
app.add_typer(rules_app, name="rules")
app.add_typer(contract_app, name="contract")
app.add_typer(workflow_app, name="workflow")

console = Console()

# ──────────────────────────────────────────────────────────────────
# Configuração
# ──────────────────────────────────────────────────────────────────

def _get_api_url() -> str:
    import os
    return os.getenv("DATAFLOW_API_URL", "http://localhost:8000/api/v1")


def _client() -> httpx.Client:
    return httpx.Client(base_url=_get_api_url(), timeout=120.0)


def _err(msg: str) -> None:
    console.print(f"[bold red]✗[/bold red] {msg}")
    raise typer.Exit(1)


def _ok(msg: str) -> None:
    console.print(f"[bold green]✓[/bold green] {msg}")


# ──────────────────────────────────────────────────────────────────
# dataflow ingest
# ──────────────────────────────────────────────────────────────────

@app.command("ingest")
def ingest(
    file_path: Path = typer.Argument(..., help="Caminho do arquivo a ingerir"),
    pipeline: str = typer.Option(None, "--pipeline", "-p", help="ID da pipeline para aplicar após ingestão"),
    dataset: str = typer.Option(None, "--dataset", "-d", help="Dataset das rules a aplicar"),
    no_treatment: bool = typer.Option(False, "--no-treatment", help="Pula tratamento automático"),
    output: str = typer.Option("table", "--output", "-o", help="Formato: table | json"),
):
    """[bold]Ingere um arquivo[/bold] (CSV, Excel, XML, JSON, PDF, Word) e exibe preview."""
    if not file_path.exists():
        _err(f"Arquivo não encontrado: {file_path}")

    console.print(f"[cyan]↑ Enviando[/cyan] [bold]{file_path.name}[/bold] ({file_path.stat().st_size / 1024:.1f} KB)...")

    with _client() as client:
        with open(file_path, "rb") as f:
            resp = client.post(
                "/ingestion/upload",
                files={"file": (file_path.name, f, "application/octet-stream")},
            )

    if resp.status_code != 200:
        _err(f"Erro na ingestão: {resp.status_code} — {resp.text}")

    data = resp.json()

    if output == "json":
        rprint(data)
        return

    _ok(f"Arquivo ingerido — Job ID: [bold]{data['job_id']}[/bold]")

    # Tabela de schema
    table = Table(title=f"Schema: {file_path.name}", show_header=True, header_style="bold cyan")
    table.add_column("Coluna", style="bold")
    table.add_column("Tipo")
    table.add_column("Nulos %", justify="right")
    table.add_column("Únicos", justify="right")

    for col in data["schema"]["columns"]:
        table.add_row(
            col["name"],
            col["dtype"],
            f"{col['null_pct']}%",
            str(col["unique_count"]),
        )
    console.print(table)
    console.print(f"\n[dim]Linhas: {data['rows']} | Colunas: {data['columns']} | Parquet: {data['file_path']}[/dim]")
    console.print(f"\n[yellow]→ Job ID para próximos passos:[/yellow] [bold]{data['job_id']}[/bold]")


# ──────────────────────────────────────────────────────────────────
# dataflow status
# ──────────────────────────────────────────────────────────────────

@app.command("status")
def status(
    job_id: str = typer.Argument(..., help="ID do job"),
    watch: bool = typer.Option(False, "--watch", "-w", help="Fica monitorando até concluir"),
):
    """Exibe o [bold]status atual[/bold] de um job."""
    import time

    with _client() as client:
        while True:
            resp = client.get(f"/jobs/{job_id}/status")
            if resp.status_code != 200:
                _err(f"Job não encontrado: {job_id}")

            data = resp.json()
            s = data["status"]
            color = {"success": "green", "failed": "red", "running": "yellow", "pending": "dim"}.get(s, "white")

            console.print(f"Job [bold]{job_id[:8]}...[/bold]  status: [{color}]{s.upper()}[/{color}]", end="")
            if data.get("progress_pct"):
                console.print(f"  ({data['progress_pct']:.0f}%)", end="")
            console.print()

            if not watch or s in ("success", "failed", "cancelled"):
                break
            time.sleep(3)
            console.clear()


# ──────────────────────────────────────────────────────────────────
# dataflow validate
# ──────────────────────────────────────────────────────────────────

@app.command("validate")
def validate_job(
    job_id: str = typer.Argument(..., help="ID do job para validar"),
    output: str = typer.Option("table", "--output", "-o"),
):
    """Exibe o [bold]relatório de qualidade[/bold] de um job tratado."""
    with _client() as client:
        resp = client.get(f"/treatment/report/{job_id}")

    if resp.status_code == 404:
        _err("Relatório não encontrado. Execute treatment antes.")
    if resp.status_code != 200:
        _err(f"Erro: {resp.text}")

    data = resp.json()

    if output == "json":
        rprint(data)
        return

    score = data.get("quality_score", 0) or 0
    color = "green" if score >= 85 else "yellow" if score >= 70 else "red"
    panel_text = (
        f"[bold {color}]Quality Score: {score:.1f}/100[/bold {color}]\n"
        f"Linhas: {data['total_rows']} | Colunas: {data['total_columns']}\n"
        f"Outliers: {data['outliers_found']} | Nulos: {data['nulls_found']} | Duplicatas: {data['duplicates_found']}"
    )
    console.print(Panel(panel_text, title=f"Relatório — Job {job_id[:8]}..."))

    if data.get("ai_analysis"):
        console.print(Panel(data["ai_analysis"], title="[cyan]Análise IA[/cyan]", border_style="cyan"))

    if data.get("suggestions"):
        table = Table(title="Sugestões IA", show_header=True, header_style="bold magenta")
        table.add_column("#")
        table.add_column("Tipo")
        table.add_column("Coluna")
        table.add_column("Título")
        table.add_column("Confiança", justify="right")
        table.add_column("Status")
        for i, s in enumerate(data["suggestions"], 1):
            conf = f"{s['confidence']*100:.0f}%" if s.get("confidence") else "-"
            table.add_row(str(i), s["suggestion_type"], s.get("column_name") or "-", s["title"], conf, s["status"])
        console.print(table)


# ──────────────────────────────────────────────────────────────────
# dataflow run
# ──────────────────────────────────────────────────────────────────

@app.command("run")
def run_pipeline(
    job_id: str = typer.Argument(..., help="ID do job (dados já ingeridos)"),
    pipeline_id: str = typer.Argument(..., help="ID da pipeline a executar"),
    output: str = typer.Option("table", "--output", "-o"),
):
    """Executa uma [bold]pipeline de transformação[/bold] em um job e exibe o diff por estágio."""
    console.print(f"[cyan]▶ Executando pipeline[/cyan] [bold]{pipeline_id[:8]}...[/bold] no job [bold]{job_id[:8]}...[/bold]")

    with _client() as client:
        resp = client.post(f"/pipelines/{pipeline_id}/execute/{job_id}")

    if resp.status_code != 200:
        _err(f"Erro ao executar pipeline: {resp.text}")

    data = resp.json()

    if output == "json":
        rprint(data)
        return

    status_color = "green" if data["status"] == "success" else "red"
    console.print(f"Status: [{status_color}]{data['status'].upper()}[/{status_color}]  |  "
                  f"Linhas: {data['total_rows_input']} → {data['total_rows_output']}")

    if data.get("stage_diffs"):
        table = Table(title="Diff por Estágio", show_header=True, header_style="bold")
        table.add_column("Estágio")
        table.add_column("Tipo")
        table.add_column("Linhas antes", justify="right")
        table.add_column("Linhas depois", justify="right")
        table.add_column("Removidas", justify="right", style="red")
        table.add_column("Cols +/-")
        table.add_column("Tempo ms", justify="right")
        table.add_column("Status")

        for diff in data["stage_diffs"].values():
            removed = diff.get("rows_before", 0) - diff.get("rows_after", 0)
            added_cols = ", ".join(f"+{c}" for c in diff.get("cols_added", []))
            rem_cols = ", ".join(f"-{c}" for c in diff.get("cols_removed", []))
            col_changes = (added_cols + " " + rem_cols).strip() or "-"
            err = "✗ " + diff["error"][:30] if diff.get("error") else "✓"
            table.add_row(
                diff["name"], diff.get("type", "-"),
                str(diff.get("rows_before", "-")), str(diff.get("rows_after", "-")),
                str(removed) if removed > 0 else "-",
                col_changes,
                f"{diff.get('duration_ms', 0):.1f}",
                err,
            )
        console.print(table)


# ──────────────────────────────────────────────────────────────────
# dataflow quality
# ──────────────────────────────────────────────────────────────────

@app.command("quality")
def quality_trend(
    data_source_id: str = typer.Argument(..., help="ID da fonte de dados"),
    days: int = typer.Option(30, "--days", "-d", help="Número de dias"),
):
    """Exibe a [bold]tendência de qualidade[/bold] ao longo do tempo."""
    with _client() as client:
        resp = client.get(f"/observability/quality-trend/{data_source_id}", params={"days": days})

    if resp.status_code != 200:
        _err(f"Erro: {resp.text}")

    data = resp.json()
    if not data:
        console.print("[yellow]Sem dados de qualidade no período informado.[/yellow]")
        return

    table = Table(title=f"Qualidade — últimos {days} dias", show_header=True, header_style="bold cyan")
    table.add_column("Data")
    table.add_column("Quality Score", justify="right")
    table.add_column("Total Linhas", justify="right")
    table.add_column("Outliers", justify="right")

    for row in data:
        score = row.get("avg_quality", 0) or 0
        color = "green" if score >= 85 else "yellow" if score >= 70 else "red"
        table.add_row(
            str(row.get("date", "-")),
            f"[{color}]{score:.1f}[/{color}]",
            str(row.get("total_rows", "-")),
            str(row.get("total_outliers", "-")),
        )
    console.print(table)


# ──────────────────────────────────────────────────────────────────
# dataflow rules validate
# ──────────────────────────────────────────────────────────────────

@rules_app.command("validate")
def rules_validate(
    rules_file: Path = typer.Argument(..., help="Caminho do arquivo .rules.yml"),
    columns: str = typer.Option("", "--columns", "-c", help="Colunas do dataset (separadas por vírgula)"),
):
    """[bold]Valida[/bold] um arquivo .rules.yml sem persistir."""
    if not rules_file.exists():
        _err(f"Arquivo não encontrado: {rules_file}")

    yaml_content = rules_file.read_text(encoding="utf-8")
    df_columns = [c.strip() for c in columns.split(",") if c.strip()] if columns else []

    with _client() as client:
        resp = client.post("/rules/validate", json={"yaml_content": yaml_content, "df_columns": df_columns})

    data = resp.json()

    if not data["valid"]:
        console.print(Panel("[bold red]Rules INVÁLIDAS[/bold red]", border_style="red"))
        for err in data["errors"]:
            console.print(f"  [red]✗[/red] [bold]{err['loc']}[/bold]: {err['msg']}")
        raise typer.Exit(1)

    _ok(f"Rules válidas — dataset: [bold]{data['dataset']}[/bold]  hash: [dim]{data['rules_hash']}[/dim]")
    console.print(f"  Regras de coluna: [bold]{data['column_rules_count']}[/bold]")
    console.print(f"  Custom rules:     [bold]{data['custom_rules_count']}[/bold]")
    console.print(f"  Alertas:          [bold]{data['alerts_count']}[/bold]")

    if data.get("warnings"):
        console.print("\n[yellow]Avisos:[/yellow]")
        for w in data["warnings"]:
            console.print(f"  [yellow]⚠[/yellow]  {w.get('message') or w}")


# ──────────────────────────────────────────────────────────────────
# dataflow rules push
# ──────────────────────────────────────────────────────────────────

@rules_app.command("push")
def rules_push(
    rules_file: Path = typer.Argument(..., help="Caminho do arquivo .rules.yml"),
    activate: bool = typer.Option(False, "--activate", "-a", help="Ativa imediatamente após upload"),
    description: str = typer.Option(None, "--description", "-d"),
):
    """[bold]Publica[/bold] um arquivo .rules.yml para o servidor (cria nova versão)."""
    if not rules_file.exists():
        _err(f"Arquivo não encontrado: {rules_file}")

    yaml_content = rules_file.read_text(encoding="utf-8")

    with _client() as client:
        resp = client.post("/rules/", json={
            "yaml_content": yaml_content,
            "activate": activate,
            "description": description,
        })

    if resp.status_code not in (200, 201):
        _err(f"Erro ao publicar: {resp.text}")

    data = resp.json()
    _ok(f"Rules publicadas — [bold]{data['dataset']}[/bold] v{data['version']}  ({data['rules_hash']})")
    if activate:
        console.print(f"  Status: [green]ACTIVE[/green]")
    else:
        console.print(f"  Status: [dim]DRAFT[/dim] — use [bold]dataflow rules activate {data['id']}[/bold] para ativar")


# ──────────────────────────────────────────────────────────────────
# dataflow rules apply
# ──────────────────────────────────────────────────────────────────

@rules_app.command("apply")
def rules_apply(
    job_id: str = typer.Argument(..., help="ID do job"),
    dataset: str = typer.Option(None, "--dataset", "-d", help="Usa rules ACTIVE deste dataset"),
    rules_id: str = typer.Option(None, "--rules-id", "-r", help="ID específico das rules"),
    dry_run: bool = typer.Option(False, "--dry-run", help="Simula sem persistir"),
):
    """[bold]Aplica rules[/bold] a um job já ingerido."""
    if not dataset and not rules_id:
        _err("Informe --dataset ou --rules-id")

    payload = {"job_id": job_id, "dry_run": dry_run}
    if dataset:
        payload["dataset"] = dataset
    if rules_id:
        payload["rules_id"] = rules_id

    console.print(f"[cyan]▶ Aplicando rules[/cyan]{'[dim] (dry-run)[/dim]' if dry_run else ''}...")

    with _client() as client:
        resp = client.post("/rules/apply", json=payload)

    if resp.status_code != 200:
        _err(f"Erro: {resp.text}")

    data = resp.json()

    delta = data["quality_delta"]
    delta_color = "green" if delta >= 0 else "red"
    delta_str = f"+{delta:.1f}" if delta >= 0 else f"{delta:.1f}"

    console.print(Panel(
        f"Linhas: {data['rows_input']} → {data['rows_output']}  (removidas: {data['rows_removed']})\n"
        f"Quality Score: {data['quality_score_before']:.1f} → {data['quality_score_after']:.1f}  "
        f"[{delta_color}]{delta_str}[/{delta_color}]",
        title=f"Resultado — dataset: {data['dataset']}{'  [DRY-RUN]' if dry_run else ''}",
    ))

    if data["changes"]:
        table = Table(title="Alterações aplicadas", show_header=True, header_style="bold")
        table.add_column("Regra")
        table.add_column("Coluna")
        table.add_column("Linhas afetadas", justify="right")
        table.add_column("Descrição")
        for c in data["changes"]:
            err_style = "red" if c.get("error") else ""
            table.add_row(
                f"[{err_style}]{c['rule']}[/{err_style}]" if err_style else c["rule"],
                c.get("column") or "-",
                str(c["rows"]),
                c["desc"][:60],
            )
        console.print(table)

    if data["alerts_fired"]:
        console.print("\n[bold red]Alertas disparados:[/bold red]")
        for alert in data["alerts_fired"]:
            sev_color = "red" if alert["severity"] == "critical" else "yellow"
            console.print(f"  [{sev_color}]⚠ [{alert['severity'].upper()}][/{sev_color}]  {alert['message']}")


# ──────────────────────────────────────────────────────────────────
# dataflow rules diff
# ──────────────────────────────────────────────────────────────────

@rules_app.command("diff")
def rules_diff(
    rules_a: str = typer.Argument(..., help="ID da versão A"),
    rules_b: str = typer.Argument(..., help="ID da versão B"),
):
    """Mostra o [bold]diff YAML[/bold] entre duas versões de rules."""
    with _client() as client:
        resp = client.get(f"/rules/diff/{rules_a}/{rules_b}")

    if resp.status_code != 200:
        _err(f"Erro: {resp.text}")

    data = resp.json()
    if not data["changed"]:
        console.print("[green]Sem diferenças entre as versões.[/green]")
        return

    diff_text = "".join(data["diff_lines"])
    syntax = Syntax(diff_text, "diff", theme="monokai", line_numbers=True)
    console.print(syntax)


# ──────────────────────────────────────────────────────────────────
# dataflow rules list
# ──────────────────────────────────────────────────────────────────

@rules_app.command("list")
def rules_list(
    dataset: str = typer.Option(None, "--dataset", "-d"),
    output: str = typer.Option("table", "--output", "-o"),
):
    """Lista todas as [bold]rules cadastradas[/bold]."""
    params = {}
    if dataset:
        params["dataset"] = dataset

    with _client() as client:
        resp = client.get("/rules/", params=params)

    data = resp.json()

    if output == "json":
        rprint(data)
        return

    table = Table(title="Rules Registry", show_header=True, header_style="bold cyan")
    table.add_column("ID (curto)")
    table.add_column("Dataset")
    table.add_column("Versão")
    table.add_column("Status")
    table.add_column("Hash")
    table.add_column("Aplicações", justify="right")
    table.add_column("Quality Score", justify="right")

    for r in data:
        status_color = {"active": "green", "draft": "dim", "deprecated": "red"}.get(r["status"], "white")
        score = r.get("last_quality_score")
        score_str = f"{score:.1f}" if score is not None else "-"
        table.add_row(
            r["id"][:8],
            r["dataset"],
            r["version"],
            f"[{status_color}]{r['status'].upper()}[/{status_color}]",
            r["rules_hash"],
            str(r["times_applied"]),
            score_str,
        )
    console.print(table)


# ──────────────────────────────────────────────────────────────────
# dataflow contract validate
# ──────────────────────────────────────────────────────────────────

@contract_app.command("validate")
def contract_validate(
    contract_file: Path = typer.Argument(..., help="Caminho do arquivo .contract.yml"),
):
    """[bold]Valida[/bold] um arquivo .contract.yml sem persistir."""
    if not contract_file.exists():
        _err(f"Arquivo não encontrado: {contract_file}")

    yaml_content = contract_file.read_text(encoding="utf-8")

    with _client() as client:
        resp = client.post(
            "/contracts/validate/yaml",
            content=yaml_content.encode(),
            headers={"Content-Type": "text/plain"},
        )

    data = resp.json()

    if not data["valid"]:
        console.print(Panel("[bold red]Contrato INVÁLIDO[/bold red]", border_style="red"))
        for err in data["errors"]:
            loc = err.get("loc", "?")
            msg = err.get("msg", err)
            console.print(f"  [red]✗[/red] [bold]{loc}[/bold]: {msg}")
        raise typer.Exit(1)

    _ok(f"Contrato válido — dataset: [bold]{data['dataset']}[/bold]  hash: [dim]{data['contract_hash']}[/dim]")
    console.print(f"  Colunas: [bold]{data['columns_count']}[/bold]")
    if data.get("pii_columns"):
        console.print(f"  Colunas PII (LGPD): [yellow]{', '.join(data['pii_columns'])}[/yellow]")


# ──────────────────────────────────────────────────────────────────
# dataflow contract push
# ──────────────────────────────────────────────────────────────────

@contract_app.command("push")
def contract_push(
    contract_file: Path = typer.Argument(..., help="Caminho do arquivo .contract.yml"),
    activate: bool = typer.Option(False, "--activate", "-a", help="Ativa imediatamente após upload"),
    description: str = typer.Option(None, "--description", "-d"),
    owner: str = typer.Option(None, "--owner"),
):
    """[bold]Publica[/bold] um arquivo .contract.yml para o servidor."""
    if not contract_file.exists():
        _err(f"Arquivo não encontrado: {contract_file}")

    yaml_content = contract_file.read_text(encoding="utf-8")

    with _client() as client:
        resp = client.post("/contracts/", json={
            "yaml_content": yaml_content,
            "activate": activate,
            "description": description,
            "owner": owner,
        })

    if resp.status_code not in (200, 201):
        _err(f"Erro ao publicar: {resp.text}")

    data = resp.json()
    _ok(f"Contrato publicado — [bold]{data['dataset']}[/bold] v{data['version']}  ({data['contract_hash']})")

    pii = data.get("pii_columns", [])
    if pii:
        console.print(f"  Colunas PII: [yellow]{', '.join(pii)}[/yellow]")

    status_label = "[green]ACTIVE[/green]" if data["status"] == "active" else "[dim]DRAFT[/dim]"
    console.print(f"  Status: {status_label}")
    if data["status"] == "draft":
        console.print(f"  → Use [bold]dataflow contract activate {data['id']}[/bold] para ativar")


# ──────────────────────────────────────────────────────────────────
# dataflow contract list
# ──────────────────────────────────────────────────────────────────

@contract_app.command("list")
def contract_list(
    dataset: str = typer.Option(None, "--dataset", "-d"),
    output: str = typer.Option("table", "--output", "-o"),
):
    """Lista todos os [bold]contratos cadastrados[/bold]."""
    params = {}
    if dataset:
        params["dataset"] = dataset

    with _client() as client:
        resp = client.get("/contracts/", params=params)

    data = resp.json()

    if output == "json":
        rprint(data)
        return

    table = Table(title="Data Contracts", show_header=True, header_style="bold cyan")
    table.add_column("ID (curto)")
    table.add_column("Dataset")
    table.add_column("Versão")
    table.add_column("Status")
    table.add_column("Hash")
    table.add_column("Validações", justify="right")
    table.add_column("Último resultado")
    table.add_column("PII cols", justify="right")

    for c in data:
        status_color = {"active": "green", "draft": "dim", "deprecated": "red"}.get(c["status"], "white")
        last_result = "✓" if c["last_validation_passed"] is True else ("✗" if c["last_validation_passed"] is False else "-")
        result_color = "green" if c["last_validation_passed"] is True else ("red" if c["last_validation_passed"] is False else "white")
        table.add_row(
            c["id"][:8],
            c["dataset"],
            c["version"],
            f"[{status_color}]{c['status'].upper()}[/{status_color}]",
            c["contract_hash"],
            str(c["times_validated"]),
            f"[{result_color}]{last_result}[/{result_color}]",
            str(len(c.get("pii_columns", []))),
        )
    console.print(table)


# ──────────────────────────────────────────────────────────────────
# dataflow contract check
# ──────────────────────────────────────────────────────────────────

@contract_app.command("check")
def contract_check(
    job_id: str = typer.Argument(..., help="ID do job para checar contra o contrato"),
    dataset: str = typer.Option(None, "--dataset", "-d", help="Dataset (usa contrato ACTIVE)"),
    contract_id: str = typer.Option(None, "--contract-id", "-c", help="ID específico do contrato"),
    output: str = typer.Option("table", "--output", "-o"),
):
    """[bold]Valida[/bold] um job contra o contrato do dataset e exibe violações."""
    if not dataset and not contract_id:
        _err("Informe --dataset ou --contract-id")

    payload: dict = {"job_id": job_id}
    if dataset:
        payload["dataset"] = dataset
    if contract_id:
        payload["contract_id"] = contract_id

    console.print(f"[cyan]▶ Validando contrato[/cyan] para job [bold]{job_id[:8]}...[/bold]...")

    with _client() as client:
        resp = client.post("/contracts/validate", json=payload)

    if resp.status_code != 200:
        _err(f"Erro: {resp.text}")

    data = resp.json()

    if output == "json":
        rprint(data)
        return

    status = "BLOQUEADO" if data["blocked"] else ("PASSOU" if data["passed"] else "FLAGGED")
    status_color = "red" if data["blocked"] else ("green" if data["passed"] else "yellow")
    icon = "✗" if data["blocked"] else ("✓" if data["passed"] else "⚠")

    q = data.get("quality") or {}
    panel_lines = [
        f"[bold {status_color}]{icon} {status}[/bold {status_color}]",
        f"Violações: [red]{data['block_violations']} BLOCK[/red]  [yellow]{data['warn_violations']} WARN[/yellow]  [dim]{data['flag_violations']} FLAG[/dim]",
    ]
    if q:
        panel_lines.append(
            f"Qualidade: completeness={q.get('completeness_pct', '?'):.1f}%  "
            f"validity={q.get('validity_pct', '?'):.1f}%  "
            f"uniqueness={q.get('uniqueness_pct', '?'):.1f}%  "
            f"consistency={q.get('consistency_score', '?'):.1f}%"
        )
    if data.get("schema_evolution") and data["schema_evolution"].get("has_breaking_changes"):
        panel_lines.append("[bold red]⚡ Breaking schema changes detectadas![/bold red]")

    console.print(Panel("\n".join(panel_lines), title=f"Contrato — {data['dataset']}"))

    if data["violations"]:
        table = Table(title="Violações", show_header=True, header_style="bold")
        table.add_column("Severidade")
        table.add_column("Coluna")
        table.add_column("Regra")
        table.add_column("Esperado")
        table.add_column("Atual")
        table.add_column("Linhas", justify="right")

        for v in data["violations"]:
            sev = v["severity"].upper()
            sev_color = {"BLOCK": "red", "WARN": "yellow", "FLAG": "dim"}.get(sev, "white")
            table.add_row(
                f"[{sev_color}]{sev}[/{sev_color}]",
                v.get("column") or "-",
                v["rule"],
                str(v.get("expected", "-"))[:40],
                str(v.get("actual", "-"))[:40],
                str(v.get("rows_affected", 0)),
            )
        console.print(table)

    if data.get("schema_evolution"):
        ev = data["schema_evolution"]
        if ev.get("columns_added"):
            console.print(f"  [green]+ Colunas adicionadas:[/green] {', '.join(ev['columns_added'])}")
        if ev.get("columns_removed"):
            console.print(f"  [red]- Colunas removidas:[/red] {', '.join(ev['columns_removed'])}")
        if ev.get("type_changes"):
            for tc in ev["type_changes"]:
                console.print(f"  [yellow]~ Tipo alterado:[/yellow] {tc['column']}  {tc['before']} → {tc['after']}")
        delta_pct = ev.get("row_count_delta_pct", 0)
        if delta_pct:
            delta_color = "red" if delta_pct < -10 else "yellow"
            console.print(f"  [{delta_color}]Volume: {ev['row_count_before']} → {ev['row_count_after']} ({delta_pct:+.1f}%)[/{delta_color}]")


# ──────────────────────────────────────────────────────────────────
# dataflow contract diff
# ──────────────────────────────────────────────────────────────────

@contract_app.command("diff")
def contract_diff(
    dataset: str = typer.Argument(..., help="Nome do dataset"),
    limit: int = typer.Option(2, "--limit", "-n", help="Número de snapshots a comparar"),
):
    """Mostra o [bold]drift de schema[/bold] entre os últimos snapshots do dataset."""
    with _client() as client:
        # Busca contrato ACTIVE para obter contract_id
        resp = client.get("/contracts/", params={"dataset": dataset, "status": "active"})

    contracts = resp.json()
    if not contracts:
        _err(f"Nenhum contrato ACTIVE para dataset '{dataset}'")

    contract_id = contracts[0]["id"]

    with _client() as client:
        resp = client.get(f"/contracts/{contract_id}/snapshots", params={"limit": limit})

    snapshots = resp.json()
    if len(snapshots) < 2:
        console.print("[yellow]Menos de 2 snapshots disponíveis — sem histórico para comparar.[/yellow]")
        return

    snap_a = snapshots[1]  # mais antigo
    snap_b = snapshots[0]  # mais recente

    with _client() as client:
        resp = client.get(f"/contracts/snapshots/{snap_a['id']}/diff/{snap_b['id']}")

    if resp.status_code != 200:
        _err(f"Erro: {resp.text}")

    data = resp.json()
    ev = data["evolution"]

    breaking_label = "[bold red]⚡ BREAKING CHANGES[/bold red]" if data["has_breaking_changes"] else "[green]✓ Sem breaking changes[/green]"

    console.print(Panel(
        f"{breaking_label}\n"
        f"Snapshot A: {snap_a['id'][:8]}  ({snap_a['row_count']:,} linhas)\n"
        f"Snapshot B: {snap_b['id'][:8]}  ({snap_b['row_count']:,} linhas)\n"
        f"Delta volume: {ev.get('row_count_delta_pct', 0):+.1f}%",
        title=f"Schema Evolution — {dataset}",
    ))

    if ev.get("columns_added"):
        console.print(f"\n[green]Colunas adicionadas ({len(ev['columns_added'])}):[/green]")
        for col in ev["columns_added"]:
            console.print(f"  + {col}")

    if ev.get("columns_removed"):
        console.print(f"\n[red]Colunas removidas ({len(ev['columns_removed'])}):[/red]")
        for col in ev["columns_removed"]:
            console.print(f"  - {col}")

    if ev.get("type_changes"):
        console.print(f"\n[yellow]Tipos alterados ({len(ev['type_changes'])}):[/yellow]")
        for tc in ev["type_changes"]:
            sev_color = "red" if tc.get("severity") == "BLOCK" else "yellow"
            console.print(f"  [{sev_color}]~[/{sev_color}] {tc['column']}: {tc['before']} → {tc['after']}")

    if ev.get("stats_drifts"):
        console.print(f"\n[magenta]Drift estatístico ({len(ev['stats_drifts'])}):[/magenta]")
        for sd in ev["stats_drifts"]:
            console.print(f"  ⚠ {sd['message']}")


# ──────────────────────────────────────────────────────────────────
# dataflow workflow validate
# ──────────────────────────────────────────────────────────────────

@workflow_app.command("validate")
def workflow_validate(
    workflow_file: Path = typer.Argument(..., help="Caminho do arquivo .workflow.yml"),
):
    """[bold]Valida[/bold] um arquivo .workflow.yml sem persistir."""
    if not workflow_file.exists():
        _err(f"Arquivo não encontrado: {workflow_file}")

    yaml_content = workflow_file.read_text(encoding="utf-8")

    with _client() as client:
        resp = client.post(
            "/workflows/validate/yaml",
            content=yaml_content.encode(),
            headers={"Content-Type": "text/plain"},
        )

    data = resp.json()

    if not data["valid"]:
        console.print(Panel("[bold red]Workflow INVÁLIDO[/bold red]", border_style="red"))
        for err in data["errors"]:
            console.print(f"  [red]✗[/red] [bold]{err.get('loc', '?')}[/bold]: {err.get('msg', err)}")
        raise typer.Exit(1)

    _ok(f"Workflow válido — [bold]{data['workflow']}[/bold]  hash: [dim]{data['workflow_hash']}[/dim]")
    console.print(f"  Stages: [bold]{data['stages_count']}[/bold]  tipos: {', '.join(data.get('stage_types', []))}")
    if data.get("has_gateways"):
        console.print("  [cyan]⟷ Gateways condicionais[/cyan]")
    if data.get("has_human_tasks"):
        console.print("  [yellow]👤 Human tasks[/yellow]")


# ──────────────────────────────────────────────────────────────────
# dataflow workflow push
# ──────────────────────────────────────────────────────────────────

@workflow_app.command("push")
def workflow_push(
    workflow_file: Path = typer.Argument(..., help="Caminho do arquivo .workflow.yml"),
    activate: bool = typer.Option(False, "--activate", "-a", help="Ativa imediatamente"),
    description: str = typer.Option(None, "--description", "-d"),
    owner: str = typer.Option(None, "--owner"),
):
    """[bold]Publica[/bold] um arquivo .workflow.yml para o servidor."""
    if not workflow_file.exists():
        _err(f"Arquivo não encontrado: {workflow_file}")

    yaml_content = workflow_file.read_text(encoding="utf-8")

    with _client() as client:
        resp = client.post("/workflows/", json={
            "yaml_content": yaml_content,
            "activate": activate,
            "description": description,
            "owner": owner,
        })

    if resp.status_code not in (200, 201):
        _err(f"Erro ao publicar: {resp.text}")

    data = resp.json()
    _ok(f"Workflow publicado — [bold]{data['name']}[/bold] v{data['version']}  ({data['workflow_hash']})")
    status_label = "[green]ACTIVE[/green]" if data["status"] == "active" else "[dim]DRAFT[/dim]"
    console.print(f"  Status: {status_label}")
    if data["status"] == "draft":
        console.print(f"  → Use [bold]dataflow workflow activate {data['id']}[/bold] para ativar")


# ──────────────────────────────────────────────────────────────────
# dataflow workflow run
# ──────────────────────────────────────────────────────────────────

@workflow_app.command("run")
def workflow_run(
    workflow_id: str = typer.Argument(..., help="ID do workflow a executar"),
    job_id: str = typer.Argument(..., help="ID do job com dados ingeridos"),
    dataset: str = typer.Option(None, "--dataset", "-d", help="Nome do dataset"),
    output: str = typer.Option("table", "--output", "-o"),
):
    """[bold]Executa[/bold] um workflow em um job e exibe o resultado."""
    console.print(f"[cyan]▶ Executando workflow[/cyan] [bold]{workflow_id[:8]}...[/bold]...")

    payload = {"job_id": job_id}
    if dataset:
        payload["dataset"] = dataset

    with _client() as client:
        resp = client.post(f"/workflows/{workflow_id}/execute", json=payload)

    if resp.status_code != 200:
        _err(f"Erro: {resp.text}")

    data = resp.json()

    if output == "json":
        rprint(data)
        return

    status = data["status"]
    status_color = {
        "success": "green", "failed": "red", "awaiting_human": "yellow",
        "running": "cyan", "cancelled": "dim",
    }.get(status, "white")

    panel_lines = [f"[bold {status_color}]{status.upper().replace('_', ' ')}[/bold {status_color}]"]
    if data.get("current_stage"):
        panel_lines.append(f"Stage atual: [bold]{data['current_stage']}[/bold]")
    if data.get("quality_score_final"):
        score = data["quality_score_final"]
        color = "green" if score >= 85 else "yellow" if score >= 70 else "red"
        panel_lines.append(f"Quality Score: [{color}]{score:.1f}/100[/{color}]")
    if data.get("total_rows_input"):
        panel_lines.append(f"Linhas: {data['total_rows_input']} → {data.get('total_rows_output', '?')}")
    if data.get("duration_seconds"):
        panel_lines.append(f"Duração: {data['duration_seconds']:.1f}s")
    if data.get("error_message"):
        panel_lines.append(f"[red]Erro: {data['error_message']}[/red]")

    console.print(Panel("\n".join(panel_lines), title=f"WorkflowRun {data['id'][:8]}..."))

    if status == "awaiting_human":
        console.print(f"\n[yellow]⏸ Aguardando revisão humana.[/yellow]")
        console.print(f"  → Use [bold]dataflow workflow tasks[/bold] para ver as tarefas pendentes")


# ──────────────────────────────────────────────────────────────────
# dataflow workflow tasks
# ──────────────────────────────────────────────────────────────────

@workflow_app.command("tasks")
def workflow_tasks(
    dataset: str = typer.Option(None, "--dataset", "-d"),
    role: str = typer.Option(None, "--role", "-r", help="Filtrar por assignee_role"),
    output: str = typer.Option("table", "--output", "-o"),
):
    """Lista [bold]tarefas humanas pendentes[/bold] de aprovação."""
    params = {}
    if dataset:
        params["dataset"] = dataset
    if role:
        params["assignee_role"] = role

    with _client() as client:
        resp = client.get("/workflows/tasks/pending", params=params)

    data = resp.json()

    if not data:
        console.print("[green]✓ Sem tarefas pendentes.[/green]")
        return

    if output == "json":
        rprint(data)
        return

    table = Table(title=f"Human Tasks Pendentes ({len(data)})", show_header=True, header_style="bold yellow")
    table.add_column("ID (curto)")
    table.add_column("Dataset")
    table.add_column("Título")
    table.add_column("Role")
    table.add_column("Quality Score", justify="right")
    table.add_column("BLOCK viol.", justify="right")
    table.add_column("Prazo")

    for t in data:
        ctx = t.get("review_context", {})
        score = ctx.get("quality_score")
        score_str = f"{score:.1f}" if score is not None else "-"
        score_color = "green" if score and score >= 85 else "yellow" if score and score >= 70 else "red"
        blocks = ctx.get("block_violations", 0)
        blocks_style = "red" if blocks else "dim"
        due = t.get("due_at", "")[:16] if t.get("due_at") else "-"
        table.add_row(
            t["id"][:8],
            t.get("dataset") or "-",
            t["title"][:50],
            t.get("assignee_role") or "-",
            f"[{score_color}]{score_str}[/{score_color}]",
            f"[{blocks_style}]{blocks}[/{blocks_style}]",
            due,
        )
    console.print(table)
    console.print(f"\n[dim]→ Use[/dim] [bold]dataflow workflow approve <task_id>[/bold] [dim]para aprovar[/dim]")


# ──────────────────────────────────────────────────────────────────
# dataflow workflow approve / reject
# ──────────────────────────────────────────────────────────────────

@workflow_app.command("approve")
def workflow_approve(
    task_id: str = typer.Argument(..., help="ID da human task"),
    decided_by: str = typer.Option("cli_user", "--by", help="Identificação do revisor"),
    notes: str = typer.Option(None, "--notes", "-n", help="Comentário da decisão"),
):
    """[bold green]Aprova[/bold green] uma human task e retoma o workflow."""
    _decide_task(task_id, "approve", decided_by, notes)


@workflow_app.command("reject")
def workflow_reject(
    task_id: str = typer.Argument(..., help="ID da human task"),
    decided_by: str = typer.Option("cli_user", "--by", help="Identificação do revisor"),
    notes: str = typer.Option(None, "--notes", "-n", help="Motivo da rejeição"),
):
    """[bold red]Rejeita[/bold red] uma human task."""
    _decide_task(task_id, "reject", decided_by, notes)


def _decide_task(task_id: str, decision: str, decided_by: str, notes: str | None):
    payload: dict = {"decision": decision, "decided_by": decided_by}
    if notes:
        payload["notes"] = notes

    with _client() as client:
        resp = client.post(f"/workflows/tasks/{task_id}/decide", json=payload)

    if resp.status_code != 200:
        _err(f"Erro: {resp.text}")

    data = resp.json()
    icon = "✓" if decision == "approve" else "✗"
    color = "green" if decision == "approve" else "red"
    _ok(f"[{color}]{icon}[/{color}] Task {decision}d — Workflow run: [bold]{data['status'].upper()}[/bold]")
    if data.get("current_stage"):
        console.print(f"  Stage atual: [bold]{data['current_stage']}[/bold]")


# ──────────────────────────────────────────────────────────────────
# Entrypoint
# ──────────────────────────────────────────────────────────────────

def main() -> None:
    app()


if __name__ == "__main__":
    main()
