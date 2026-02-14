import os
import json
from datetime import datetime
from typing import List, Set

DATE_FMT = "%Y-%m-%d"

def list_date_dirs(base_path: str) -> List[str]:
    """Return folder names like '2022-09-1' inside base_path."""
    if not os.path.exists(base_path):
        return []
    dirs = []
    for name in os.listdir(base_path):
        full = os.path.join(base_path, name)
        if os.path.isdir(full):
            try:
                datetime.strptime(name, DATE_FMT)
                dirs.append(name)
            except ValueError:
                pass
    return sorted(dirs, key=lambda d: datetime.strptime(d, DATE_FMT))

def load_checkpoint(path: str) -> Set[str]:
    if not os.path.exists(path):
        return set()
    with open(path, "r", encoding="utf-8") as f:
        obj = json.load(f)
    return set(obj.get("processed_dates", []))

def save_checkpoint(path: str, processed_dates: Set[str]) -> None:
    os.makedirs(os.path.dirname(path), exist_ok=True)
    with open(path, "w", encoding="utf-8") as f:
        json.dump({"processed_dates": sorted(list(processed_dates))}, f, ensure_ascii=False, indent=2)

def ensure_dir(path: str) -> None:
    os.makedirs(path, exist_ok=True)