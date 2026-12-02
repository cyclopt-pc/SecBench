import csv
import json
import os
from typing import List, Dict, Any, Tuple, Optional, Union
from dotenv import load_dotenv

TIMESTAMP_KEYS = ["sample_milliseconds", "timestamp", "time", "sample_time"]


def resolve_results_dir(override_dir: Optional[str] = None) -> List[str]:
    """Find the configured 'results' directory strictly inside the GUI folder,
    respecting .env and config.json.
    """
    gui_dir = os.path.dirname(os.path.abspath(__file__))
    load_dotenv(os.path.join(gui_dir, ".env"), override=True)

    target_dir = override_dir or os.environ.get("RESULTS_DIR")

    if not target_dir:
        config_path = os.path.join(gui_dir, "config.json")
        if os.path.isfile(config_path):
            try:
                with open(config_path, "r", encoding="utf-8") as f:
                    cfg = json.load(f)
                    target_dir = cfg.get("results_dir")
            except Exception:
                pass

    if not target_dir:
        target_dir = "./results"

    # Strictly resolve relative to the GUI folder (gui_dir), NEVER root/os.getcwd()!
    res_path = os.path.abspath(os.path.join(gui_dir, target_dir))
    os.makedirs(res_path, exist_ok=True)
    return [res_path]


def resolve_csv_path(p: str) -> Optional[str]:
    """Resolves relative or basename CSV file inputs strictly within the GUI results directory."""
    if not p or not isinstance(p, str):
        return None

    rdirs = resolve_results_dir()

    if os.path.isabs(p) and os.path.isfile(p) and os.path.getsize(p) > 0:
        return p

    for rdir in rdirs:
        cand = os.path.join(rdir, p)
        if os.path.isfile(cand) and os.path.getsize(cand) > 0:
            return cand
        cand_csv = os.path.join(rdir, f"{p}.csv" if not p.endswith(".csv") else p)
        if os.path.isfile(cand_csv) and os.path.getsize(cand_csv) > 0:
            return cand_csv

    return None


def list_csv_files() -> List[Dict[str, str]]:
    """Lists all available CSV telemetry files inside the configured results directory
    (including subdirectories).
    """
    dirs = resolve_results_dir()
    csv_files = []
    seen = set()

    for d in dirs:
        if not os.path.isdir(d):
            continue
        for root, _, files in os.walk(d):
            for fname in sorted(files):
                if fname.endswith(".csv"):
                    full_path = os.path.join(root, fname)
                    if full_path not in seen:
                        seen.add(full_path)
                        rel_path = os.path.relpath(full_path, d)
                        csv_files.append({
                            "label": rel_path if rel_path != fname else fname,
                            "value": full_path,
                            "filename": fname
                        })
    return csv_files


def inspect_csv_columns(csv_paths: Union[str, List[str]]) -> Dict[str, Any]:
    """Read CSV header(s) to discover metric columns and sample data types across
    one or multiple files.
    """
    if not csv_paths:
        return {
            "headers": [], "timestamp_col": None, "metric_cols": [],
            "categories": {}, "all_columns": []
        }

    paths = [csv_paths] if isinstance(csv_paths, str) else csv_paths

    all_metric_cols = []
    seen_metrics = set()
    first_timestamp_col = None

    for p in paths:
        real_p = resolve_csv_path(p)
        if not real_p:
            continue

        try:
            with open(real_p, "r", newline="", encoding="utf-8") as f:
                reader = csv.reader(f)
                headers = next(reader, [])
        except Exception:
            continue

        timestamp_col = None
        for h in headers:
            clean_h = h.strip()
            if clean_h == "sample_milliseconds":
                timestamp_col = clean_h
                break

        if not timestamp_col:
            for h in headers:
                clean_h = h.strip()
                if not clean_h:
                    continue
                if (
                    clean_h.lower() in TIMESTAMP_KEYS
                    or "timestamp" in clean_h.lower()
                    or "milliseconds" in clean_h.lower()
                ):
                    timestamp_col = clean_h
                    break

        if not timestamp_col and headers:
            timestamp_col = headers[0].strip()

        for h in headers:
            clean_h = h.strip()
            if not clean_h or clean_h == timestamp_col:
                continue
            if clean_h not in seen_metrics:
                seen_metrics.add(clean_h)
                all_metric_cols.append(clean_h)

        if not first_timestamp_col:
            first_timestamp_col = timestamp_col

    categories = categorize_metrics(all_metric_cols)

    return {
        "timestamp_col": first_timestamp_col,
        "metric_cols": all_metric_cols,
        "categories": categories,
        "all_columns": all_metric_cols
    }


def categorize_metrics(metric_cols: List[str]) -> Dict[str, List[str]]:
    """Group metric column names into intuitive UI categories."""
    cats = {
        "CPU Metrics": [],
        "System Memory & Swap": [],
        "Disk & Storage I/O": [],
        "Network I/O": [],
        "GPU Metrics": [],
        "Other / Process Metrics": []
    }

    for col in metric_cols:
        lcol = col.lower()
        if "gpu" in lcol:
            cats["GPU Metrics"].append(col)
        elif (
            "cpu" in lcol
            or "user_seconds" in lcol
            or "system_seconds" in lcol
        ):
            # Cgroup and aggregate CPU time fields use *_seconds rather than
            # including the word "cpu" in their flattened column name.
            cats["CPU Metrics"].append(col)
        elif "memory" in lcol or "swap" in lcol or "ram" in lcol:
            cats["System Memory & Swap"].append(col)
        elif "disk" in lcol or "io_counters" in lcol or "read_" in lcol or "write_" in lcol:
            cats["Disk & Storage I/O"].append(col)
        elif "net" in lcol or "bytes_sent" in lcol or "bytes_recv" in lcol or "packets" in lcol:
            cats["Network I/O"].append(col)
        else:
            cats["Other / Process Metrics"].append(col)

    # Remove empty categories
    return {k: v for k, v in cats.items() if v}


def _safe_float(val: Any, default: Optional[float] = None) -> Optional[float]:
    try:
        if val is None or val == "":
            return default
        return float(val)
    except (ValueError, TypeError):
        return default


def load_single_csv_data(
    csv_path: str,
    timestamp_col: str,
    selected_metrics: List[str],
    window: Optional[int] = None
) -> Tuple[List[float], Dict[str, List[Optional[float]]], int]:
    """Reads a single CSV file and parses timestamps and selected metric data."""
    real_p = resolve_csv_path(csv_path)
    if not real_p:
        return [], {m: [] for m in selected_metrics}, 0

    timestamps = []
    data_dict = {m: [] for m in selected_metrics}

    try:
        with open(real_p, "r", newline="", encoding="utf-8") as f:
            reader = csv.DictReader(f)
            if not reader.fieldnames:
                return [], {m: [] for m in selected_metrics}, 0

            ts_key = (
                timestamp_col
                if (timestamp_col and timestamp_col in reader.fieldnames)
                else reader.fieldnames[0]
            )

            rows = list(reader)
            total_rows = len(rows)

            if window and window > 0 and total_rows > window:
                rows = rows[-window:]

            for row in rows:
                timestamps.append(_safe_float(row.get(ts_key, 0.0), default=0.0))
                for m in selected_metrics:
                    data_dict[m].append(_safe_float(row.get(m, ""), default=None))

        return timestamps, data_dict, total_rows

    except Exception:
        return [], {m: [] for m in selected_metrics}, 0


def load_multi_csv_data(
    csv_paths: Union[str, List[str]],
    timestamp_col: str,
    selected_metrics: Union[List[str], Dict[str, List[str]]],
    window: Optional[int] = None
) -> Dict[str, Tuple[List[float], Dict[str, List[float]], int]]:
    """
    Reads one or multiple CSV files and returns a dictionary:
    { file_label: (timestamps, data_dict, total_rows) }
    Supports per-CSV selected metrics mapping.
    """
    paths = [csv_paths] if isinstance(csv_paths, str) else csv_paths
    result = {}

    for p in paths:
        fname = os.path.basename(p)
        if isinstance(selected_metrics, dict):
            metrics_for_p = selected_metrics.get(p) or selected_metrics.get(fname) or []
        else:
            metrics_for_p = selected_metrics

        ts, data_dict, total = load_single_csv_data(p, timestamp_col, metrics_for_p, window)
        result[fname] = (ts, data_dict, total)

    return result
