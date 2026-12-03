"""Monthly dataset downloads. The remote manifest stays on the server."""
import hashlib
import json
import os
import re
import tempfile
import urllib.request
import urllib.parse
import urllib.error
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime
from pathlib import Path

from . import datasets as old

FILE = re.compile(r"^(\d{4})/(0[1-9]|1[0-2])/(part|delta|filing)-[a-f0-9]{64}\.parquet$")


def dataset_name(dataset):
    value = str(dataset).strip().strip("/")
    if value.lower().replace("-", "_") == "standardized_text":
        return "standardized_text/doc2struct"
    if value in ("standardized_text", "standardized_text/doc2struct"):
        return "standardized_text/doc2struct"
    if value.startswith("datasets2/"):
        return value[10:]
    if value.startswith(("metadata/", "monitor-dumps/", "sec-filings/")):
        return None
    path = old.resolve_path(dataset)
    if path.startswith("datasets/") and path.endswith("/data.parquet"):
        return path[9:-13]
    return None


def billing(headers):
    names = {"total_charge": "X-Datamule-Cost", "remaining_balance": "X-Datamule-Remaining-Balance", "remaining_api_key_credits": "X-Datamule-Remaining-Api-Key-Credits"}
    return {key: float(headers[name]) for key, name in names.items() if headers.get(name) is not None}


def sum_billing(bills):
    result = {"total_charge": sum(b.get("total_charge", 0) or 0 for b in bills)}
    for field in ("remaining_balance", "remaining_api_key_credits"):
        result[field] = min((b[field] for b in bills if b.get(field) is not None), default=None)
    return result


def get_paths(dataset, api_key=None, year=None):
    name = dataset_name(dataset)
    if name is None:
        raise ValueError("This dataset does not use monthly partitions.")
    body = {"dataset": name}
    if year is not None:
        body["year"] = old._standardized_text_year(year)
    request = urllib.request.Request(f"{old.API_BASE_URL}/v3/get-dataset-paths", data=json.dumps(body).encode(), headers={"Authorization": f"Bearer {old.get_api_key(api_key)}", "Content-Type": "application/json"})
    try:
        with old._urlopen(request) as response:
            paths = json.load(response)["paths"]
            prefix = f"datasets2/{name}/"
            if not isinstance(paths, list) or any(not isinstance(p, str) or not p.startswith(prefix) or not FILE.fullmatch(p[len(prefix):]) or "/filing-" in p for p in paths) or len(set(paths)) != len(paths):
                raise ValueError("Invalid dataset paths response.")
            base = response.headers.get("X-Dataset-Download-Base", "https://datasets.datamule.xyz").rstrip("/")
            parsed = urllib.parse.urlsplit(base)
            if parsed.scheme != "https" or not parsed.netloc or parsed.username or parsed.query or parsed.fragment:
                raise ValueError("Invalid dataset download origin.")
            return {"paths": paths, "download_base": base, "as_of": int(response.headers["X-Dataset-As-Of"]), "billing": billing(response.headers)}
    except urllib.error.HTTPError as exc:
        raise old._api_error(exc) from exc


def key_month(key):
    date = key.split("/")[3 if key.startswith("sec-filings/standardized_text/") else 2]
    return date[:7].replace("-", "/")


def download_folder(dataset, filename, api_key, chunk_size, from_storage, accession, year):
    import pyarrow.parquet as pq
    name = dataset_name(dataset)
    if year is not None:
        if name != "standardized_text/doc2struct":
            raise ValueError("year is only supported for standardized_text")
        year = old._standardized_text_year(year)
    if chunk_size <= 0:
        raise ValueError("chunk_size must be positive")
    root = Path(filename or (name.replace("/", "_") + (f"-{year}" if year else ""))).resolve()
    root.mkdir(parents=True, exist_ok=True)
    table = "standardized_text" if name.startswith("standardized_text/") else None if name == "simple_xbrl" else name.split("/")[1]
    if accession is not None and from_storage == "daily":
        raise ValueError("accession downloads require per-filing storage.")
    bills, wanted, local = [], set(), []
    def destination(relative):
        path = root / relative
        if not path.resolve().is_relative_to(root):
            raise ValueError("Dataset output escapes its directory.")
        path.parent.mkdir(parents=True, exist_ok=True)
        return path
    def fetch(item):
        key, listing = item
        relative = key[len(f"datasets2/{name}/"):]
        target = destination(relative)
        if target.exists():
            try:
                pq.read_metadata(target)
                return target, {}
            except Exception:
                pass
        request = urllib.request.Request(f"{listing['download_base']}/{key}", headers={"Authorization": f"Bearer {old.get_api_key(api_key)}", "Accept-Encoding": "identity"})
        temporary = None
        try:
            with old._urlopen(request) as response, tempfile.NamedTemporaryFile(dir=target.parent, delete=False) as output:
                temporary = Path(output.name)
                digest, size = hashlib.sha256(), 0
                while True:
                    data = response.read(chunk_size)
                    if not data:
                        break
                    output.write(data)
                    digest.update(data)
                    size += len(data)
                if digest.hexdigest() != target.stem.split("-", 1)[1] or size != int(response.headers["Content-Length"]):
                    raise IOError("Incomplete or corrupt dataset part.")
                bill = billing(response.headers)
                bills.append(bill)
            os.replace(temporary, target)
            return target, bill
        finally:
            if temporary is not None:
                temporary.unlink(missing_ok=True)
    listing = None
    if from_storage != "delta" and accession is None:
        for attempt in range(3):
            listing = get_paths(dataset, api_key, year)
            bills.append(listing["billing"])
            try:
                with ThreadPoolExecutor(max_workers=16) as executor:
                    results = list(executor.map(fetch, [(key, listing) for key in listing["paths"]]))
                local = [path for path, _ in results]
                wanted.update(local)
                break
            except urllib.error.HTTPError as exc:
                if exc.code != 404 or attempt == 2:
                    raise old._api_error(exc) from exc
    candidates = set()
    numbers = old.normalize_accessions(accession) if accession is not None else None
    if numbers is not None:
        candidates = old._accession_keys(table, numbers, api_key)
    elif from_storage != "daily":
        now = datetime.now(old.EASTERN)
        dates = old._delta_filing_dates(listing["as_of"], now) if listing else [old._last_delta_filing_date(now).isoformat()]
        candidates = old._delta_keys_for_dates(table, dates, api_key)
    if year is not None:
        candidates = {key for key in candidates if key_month(key).startswith(str(year))}
    downloaded = []
    with tempfile.TemporaryDirectory(dir=root) as temporary:
        additions, links = old._download_delta_files(candidates, temporary, api_key, chunk_size)
        bills.extend(link.get("billing", {}) for link in links)
        for path, key in additions:
            target = destination(f"{key_month(key)}/filing-{hashlib.sha256(key.encode()).hexdigest()}.parquet")
            staged = Path(temporary) / "normalized.parquet"
            old._merge_parquet([(path, key)], staged)
            os.replace(staged, target)
            wanted.add(target)
            downloaded.append(key)
    # Only remove our retired files after every replacement is downloaded.
    for path in root.glob("*/*/*.parquet"):
        relative = path.relative_to(root).as_posix()
        if FILE.fullmatch(relative) and (year is None or relative.startswith(f"{year}/")) and path not in wanted:
            if not path.resolve().is_relative_to(root):
                raise ValueError("Refusing to remove a file outside the dataset directory.")
            path.unlink()
    total = sum(path.stat().st_size for path in wanted)
    cost = sum(b.get("total_charge", 0) or 0 for b in bills)
    minimum = lambda field: min((b[field] for b in bills if b.get(field) is not None), default=None)
    result = {"filename": str(root), "files": sorted(str(p) for p in wanted), "object_key": f"datasets2/{name}/", "object_keys": downloaded, "size_bytes": total, "size_gb": total / 1e9, "cost": cost, "remaining_balance": minimum("remaining_balance"), "remaining_api_key_credits": minimum("remaining_api_key_credits")}
    result["billing"] = {"total_charge": cost, "remaining_balance": result["remaining_balance"], "remaining_api_key_credits": result["remaining_api_key_credits"]}
    if numbers is not None:
        present = {key.rsplit("/", 1)[1][:-8] for key in downloaded}
        result.update(accession=numbers, missing_accessions=[n for n in numbers if n not in present])
    print(f"Downloaded {len(wanted)} files to {root}; cost ${cost:.4f}")
    return result
