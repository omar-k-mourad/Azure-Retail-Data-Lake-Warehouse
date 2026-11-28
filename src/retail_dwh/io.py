from pathlib import Path
import zipfile
import pandas as pd

def extract_archive(archive_path: str | Path, raw_root: str | Path) -> dict[str, Path]:
    archive_path, raw_root = Path(archive_path), Path(raw_root)
    if not archive_path.exists():
        raise FileNotFoundError(f"Archive not found: {archive_path}")
    raw_root.mkdir(parents=True, exist_ok=True)
    extracted = {}
    with zipfile.ZipFile(archive_path) as zf:
        for member in zf.namelist():
            if not member.lower().endswith(".csv"):
                continue
            # Prevent path traversal from untrusted ZIP members.
            filename = Path(member).name
            stem = filename.replace("olist_", "").replace("_dataset.csv", "").replace(".csv", "")
            entity = stem
            target = raw_root / entity / filename
            target.parent.mkdir(parents=True, exist_ok=True)
            with zf.open(member) as src, target.open("wb") as dst:
                dst.write(src.read())
            extracted[filename] = target
    return extracted

def read_csv(path: str | Path) -> pd.DataFrame:
    return pd.read_csv(path, low_memory=False)

def write_frame(df: pd.DataFrame, path: str | Path, file_format: str = "parquet") -> Path:
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    if file_format == "parquet":
        df.to_parquet(path.with_suffix(".parquet"), index=False)
        return path.with_suffix(".parquet")
    if file_format == "csv":
        df.to_csv(path.with_suffix(".csv"), index=False)
        return path.with_suffix(".csv")
    raise ValueError("file_format must be 'parquet' or 'csv'")
