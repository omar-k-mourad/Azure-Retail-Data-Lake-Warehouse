from pathlib import Path
import pandas as pd

def profile_dataframe(df: pd.DataFrame, entity: str) -> dict:
    return {
        "entity": entity,
        "row_count": int(len(df)),
        "column_count": int(len(df.columns)),
        "columns": [
            {
                "name": str(c),
                "dtype": str(df[c].dtype),
                "null_count": int(df[c].isna().sum()),
                "null_pct": round(float(df[c].isna().mean() * 100), 4),
                "distinct_count": int(df[c].nunique(dropna=True)),
            } for c in df.columns
        ],
    }

def entity_name(filename: str) -> str:
    return filename.replace("olist_", "").replace("_dataset.csv", "").replace(".csv", "")


def profile_frames(frames: dict[str, pd.DataFrame]) -> tuple[pd.DataFrame, dict[str, dict]]:
    """Profile already-loaded source files: (summary table, per-entity profiles)."""
    summaries, profiles = [], {}
    for filename, df in frames.items():
        entity = entity_name(filename)
        p = profile_dataframe(df, entity)
        profiles[entity] = p
        summaries.append({
            "entity": entity, "file": filename, "rows": p["row_count"],
            "columns": p["column_count"],
            "total_nulls": sum(c["null_count"] for c in p["columns"]),
        })
    return pd.DataFrame(summaries), profiles


def profile_archive(extracted: dict[str, Path], output_dir: str | Path) -> pd.DataFrame:
    output_dir = Path(output_dir)
    output_dir.mkdir(parents=True, exist_ok=True)
    summaries = []
    for filename, path in extracted.items():
        df = pd.read_csv(path, low_memory=False)
        entity = filename.replace("olist_", "").replace("_dataset.csv", "").replace(".csv", "")
        p = profile_dataframe(df, entity)
        summaries.append({
            "entity": entity, "file": filename, "rows": p["row_count"],
            "columns": p["column_count"],
            "total_nulls": sum(c["null_count"] for c in p["columns"]),
        })
        (output_dir / f"{entity}_profile.json").write_text(
            __import__("json").dumps(p, indent=2), encoding="utf-8"
        )
    summary = pd.DataFrame(summaries)
    summary.to_csv(output_dir / "profile_summary.csv", index=False)
    return summary
