import shutil
from pathlib import Path

def ensure_dir(path: str) -> None:
    Path(path).mkdir(parents=True, exist_ok=True)

def move_to_archive(src_path: str, archive_dir: str) -> str:
    """Move a processed file to archive directory. Returns the new path."""
    ensure_dir(archive_dir)
    src = Path(src_path)
    dest = Path(archive_dir) / src.name
    # Overwrite if exists (idempotent reruns)
    if dest.exists():
        dest.unlink()
    shutil.move(str(src), str(dest))
    return str(dest)

def resolve_input_file(raw_dir: str, dataset: str, ds_nodash: str) -> str:
    """Execution-date based file selection."""
    filename = f"{dataset}_{ds_nodash}.csv"
    return str(Path(raw_dir) / filename)
