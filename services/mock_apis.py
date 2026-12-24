from collections import deque
from datetime import date
from math import ceil
from threading import Lock
from time import monotonic
from urllib.error import HTTPError, URLError
from urllib.parse import urlencode
from urllib.request import urlopen
import json
import os

from fastapi import FastAPI, HTTPException, Query

from services.common import PREPARED, STATE, chaos_level, json_lines, record_chaos, write_json_lines

fx_api = FastAPI(title="MiniBank FX Rates")
credit_api = FastAPI(title="MiniBank Credit Bureau")
recent_credit_requests = deque()
credit_request_lock = Lock()
fault_lock = Lock()
injected_faults = set()


def fail_first_request(service):
    level = chaos_level()
    if level == 0:
        return
    with fault_lock:
        if service in injected_faults:
            return
        status = 429 if level == 1 else 500
        record_chaos(service, "http_error", status=status)
        injected_faults.add(service)
    headers = {"Retry-After": "1"} if status == 429 else None
    raise HTTPException(status, "Simulated source error", headers=headers)


@fx_api.get("/health")
def fx_health():
    return {"status": "ok"}


@credit_api.get("/health")
def credit_health():
    if not (PREPARED / "credit_scores.jsonl").is_file():
        raise HTTPException(503, "Run prepare-data to create credit_scores.jsonl")
    return {"status": "ok"}


@fx_api.get("/rates")
def get_rates(on: date = Query(alias="date"), base: str = Query(default="USD", pattern=r"^[A-Z]{3}$")):
    fail_first_request("fx-rate-api")
    cache = STATE / "fx" / f"{base}-{on}.jsonl"
    if cache.exists():
        return next(json_lines(cache))
    endpoint = os.getenv("FRANKFURTER_RATES_URL", "https://api.frankfurter.dev/v2/rates")
    try:
        with urlopen(f"{endpoint}?{urlencode({'date': on.isoformat(), 'base': base})}", timeout=15) as response:
            rates = json.load(response)
    except HTTPError as error:
        if error.code in (400, 422):
            raise HTTPException(422, "Frankfurter rejected the base currency or date") from error
        if error.code == 404:
            raise HTTPException(404, "Frankfurter has no rates for this currency or date") from error
        raise HTTPException(502, "Frankfurter returned an upstream error") from error
    except (URLError, TimeoutError, ValueError) as error:
        raise HTTPException(502, "Frankfurter is unavailable for this request") from error
    if not isinstance(rates, list):
        raise HTTPException(502, "Frankfurter returned an unexpected payload")
    value = {"requested_date": on.isoformat(), "base": base, "rates": rates}
    write_json_lines(cache, [value])
    return value


def scores():
    try:
        return list(json_lines(PREPARED / "credit_scores.jsonl"))
    except FileNotFoundError as error:
        raise HTTPException(503, "Run prepare-data to create credit_scores.jsonl") from error


@credit_api.get("/scores")
def get_scores(page: int = Query(1, ge=1), page_size: int = Query(50, ge=1, le=100)):
    fail_first_request("credit-bureau-api")
    limit = int(os.getenv("MINIBANK_CREDIT_RPM", "60"))
    if limit < 1:
        raise ValueError("MINIBANK_CREDIT_RPM must be positive")
    with credit_request_lock:
        now = monotonic()
        while recent_credit_requests and recent_credit_requests[0] <= now - 60:
            recent_credit_requests.popleft()
        if len(recent_credit_requests) >= limit:
            retry_in = ceil(60 - (now - recent_credit_requests[0]))
            raise HTTPException(429, "Credit bureau rate limit", headers={"Retry-After": str(retry_in)})
        recent_credit_requests.append(now)
    rows = scores()
    start = (page - 1) * page_size
    end = start + page_size
    return {"page": page, "next_page": page + 1 if end < len(rows) else None, "scores": rows[start:end]}
