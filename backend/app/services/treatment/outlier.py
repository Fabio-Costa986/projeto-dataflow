"""
Detecção de outliers com múltiplos métodos: IQR, Z-Score, Isolation Forest.
"""
import polars as pl
import numpy as np
from dataclasses import dataclass
from typing import Any

from app.core.logging import get_logger

logger = get_logger("treatment.outlier")


@dataclass
class OutlierResult:
    column: str
    row_index: int
    value: Any
    method: str
    score: float


class OutlierDetector:

    def __init__(self, config: dict | None = None):
        cfg = config or {}
        self.zscore_threshold: float = cfg.get("zscore_threshold", 3.0)
        self.iqr_multiplier: float = cfg.get("iqr_multiplier", 1.5)
        self.contamination: float = cfg.get("contamination", 0.05)  # isolation forest

    def detect_all(self, df: pl.DataFrame) -> list[OutlierResult]:
        """Detecta outliers em todas as colunas numéricas."""
        results: list[OutlierResult] = []
        numeric_cols = [
            col for col in df.columns
            if df[col].dtype in (pl.Int64, pl.Float64, pl.Int32, pl.Float32, pl.Int16, pl.UInt64)
        ]
        for col in numeric_cols:
            series = df[col].drop_nulls()
            if len(series) < 4:
                continue
            results.extend(self._iqr(df, col))
            results.extend(self._zscore(df, col))

        # Isolation Forest multivariado se houver colunas suficientes
        if len(numeric_cols) >= 2:
            results.extend(self._isolation_forest(df, numeric_cols))

        # Remove duplicatas (mesmo row+col detectado por múltiplos métodos)
        seen: set[tuple] = set()
        unique: list[OutlierResult] = []
        for r in results:
            key = (r.column, r.row_index)
            if key not in seen:
                seen.add(key)
                unique.append(r)

        logger.info("outliers_detected", total=len(unique), columns=len(numeric_cols))
        return unique

    def _iqr(self, df: pl.DataFrame, col: str) -> list[OutlierResult]:
        series = df[col]
        q1 = series.quantile(0.25)
        q3 = series.quantile(0.75)
        if q1 is None or q3 is None:
            return []
        iqr = q3 - q1
        lower = q1 - self.iqr_multiplier * iqr
        upper = q3 + self.iqr_multiplier * iqr

        results = []
        for i, val in enumerate(series.to_list()):
            if val is not None and (val < lower or val > upper):
                score = abs(val - ((lower + upper) / 2)) / max(iqr, 1e-9)
                results.append(OutlierResult(col, i, val, "iqr", round(score, 4)))
        return results

    def _zscore(self, df: pl.DataFrame, col: str) -> list[OutlierResult]:
        series = df[col].drop_nulls()
        mean = series.mean()
        std = series.std()
        if not std or std == 0:
            return []

        results = []
        for i, val in enumerate(df[col].to_list()):
            if val is not None:
                z = abs((val - mean) / std)
                if z > self.zscore_threshold:
                    results.append(OutlierResult(col, i, val, "zscore", round(z, 4)))
        return results

    def _isolation_forest(self, df: pl.DataFrame, numeric_cols: list[str]) -> list[OutlierResult]:
        try:
            from sklearn.ensemble import IsolationForest
        except ImportError:
            return []

        data = df.select(numeric_cols).fill_null(0).to_numpy()
        model = IsolationForest(contamination=self.contamination, random_state=42, n_jobs=-1)
        scores = model.fit_predict(data)
        anomaly_scores = -model.score_samples(data)

        results = []
        for i, (label, score) in enumerate(zip(scores, anomaly_scores)):
            if label == -1:
                # Aponta a coluna com maior desvio para este ponto
                row_values = data[i]
                col_means = data.mean(axis=0)
                worst_col_idx = int(np.argmax(np.abs(row_values - col_means)))
                col_name = numeric_cols[worst_col_idx]
                results.append(OutlierResult(col_name, i, float(row_values[worst_col_idx]), "isolation_forest", round(float(score), 4)))
        return results
