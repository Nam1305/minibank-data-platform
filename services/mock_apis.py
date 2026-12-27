from collections import Counter, deque
from datetime import date
from functools import wraps
from math import ceil
from threading import Lock
from time import monotonic, sleep
from urllib.error import HTTPError, URLError
from urllib.parse import urlencode
from urllib.request import urlopen
import json
import os

from fastapi import FastAPI, HTTPException, Query

from services.common import PREPARED, STATE, chaos_level, json_lines, record_chaos, write_json_lines
from services.feed import Feed

fx_api = FastAPI(title="MiniBank FX Rates")
credit_api = FastAPI(title="MiniBank Credit Bureau")
recent_credit_requests = deque()
credit_request_lock = Lock()
fault_lock = Lock()
request_counts = Counter()


def shown(stream, items):
    """Show each call on the dashboard with its status and the first few items of the response."""
    feed = Feed(stream)

    def decorate(endpoint):
        @wraps(endpoint)
        def call(**query):
            request = {name: str(value) for name, value in query.items()}
            try:
                body = endpoint(**query)
            except HTTPException as error:
                feed.add(stream, {"request": request, "status": error.status_code, "detail": error.detail},
                         "http_error")
                raise
            feed.add(stream, {"request": request, "status": 200, "items": len(body[items]),
                              "response": {**body, items: body[items][:3]}})
            return body
        return call
    return decorate


def next_fault(service, level):
    """Level 1 fails requests 1, 11, 21... Level 2 fails 1, 6, 11... and rotates the fault.

    Failures are never consecutive, so one retry is enough when requests are sequential.
    """
    with fault_lock:
        number = request_counts[service]
        request_counts[service] += 1
    if level == 1:
        return 429 if number % 10 == 0 else None
    return (500, 429, "timeout")[number // 5 % 3] if number % 5 == 0 else None


def inject_fault(service):
    level = chaos_level()
    fault = next_fault(service, level) if level else None
    if fault is None:
        return
    if fault == "timeout":
        seconds = float(os.getenv("CHAOS_TIMEOUT_SECONDS", "30"))
        record_chaos(service, "timeout", seconds=seconds)
        sleep(seconds)
        raise HTTPException(504, "Simulated source timeout")
    record_chaos(service, "http_error", status=fault)
    raise HTTPException(fault, "Simulated source error", headers={"Retry-After": "1"} if fault == 429 else None)


@fx_api.get("/health")
def fx_health():
    return {"status": "ok"}


@credit_api.get("/health")
def credit_health():
    if not (PREPARED / "credit_scores.jsonl").is_file():
        raise HTTPException(503, "Run prepare-data to create credit_scores.jsonl")
    return {"status": "ok"}


@fx_api.get("/rates")
@shown("fx-rate-api", "rates")
def get_rates(on: date = Query(alias="date"), base: str = Query(default="USD", pattern=r"^[A-Z]{3}$")):
    inject_fault("fx-rate-api")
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
@shown("credit-bureau-api", "scores")
def get_scores(page: int = Query(1, ge=1), page_size: int = Query(50, ge=1, le=100)):
    inject_fault("credit-bureau-api")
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
