import http.client
import json
import logging
import math
import random
import re
import time
import urllib.error
import urllib.request
import uuid
from hashlib import sha256


class APIError(Exception):
    def __init__(self, path, status, reference, body=None, ambiguous=False):
        self.status = status
        self.body = body
        self.ambiguous = ambiguous
        self.reference = reference
        super().__init__(f"{path} · {status or 'нет ответа'} · запрос {reference}")

    @property
    def transient(self):
        return self.status in (None, 408, 429) or 500 <= self.status <= 599

    @property
    def item_rejection(self):
        code = self.body.get("code") if isinstance(self.body, dict) else None
        return self.status in (400, 406, 409) and code != "IncorrectRequestBody"


class ContractError(Exception):
    pass


class Deferred(ContractError):
    pass


class NoRedirect(urllib.request.HTTPRedirectHandler):
    def redirect_request(self, req, fp, code, msg, headers, newurl):
        return None


class Limiter:
    def __init__(self, interval):
        self.interval = interval
        self.next_at = 0.0

    def wait(self, guard, max_wait):
        guard()
        if self.next_at - time.monotonic() > max(max_wait, 10 * self.interval):
            raise Deferred("WB запросил длительную паузу. Следующий проход сохранит этот лимит.")
        while (remaining := self.next_at - time.monotonic()) > 0:
            time.sleep(min(remaining, 0.2))
            guard()
        self.next_at = time.monotonic() + self.interval

    def defer(self, seconds):
        self.next_at = max(self.next_at, time.monotonic() + seconds)

    def observe(self, status, headers):
        if 400 <= status < 500:
            self.next_at += 9 * self.interval
        if status != 429:
            return
        for name in ("X-Ratelimit-Retry", "Retry-After"):
            try:
                delay = float(headers.get(name, ""))
                if math.isfinite(delay) and delay >= 0:
                    self.defer(delay)
            except ValueError:
                continue


class WB:
    ATTEMPTS = 3

    def __init__(self, config, log: logging.Logger):
        self.config = config
        self.log = log
        self.opener = urllib.request.build_opener(NoRedirect)
        self.market_limit = Limiter(config.market_interval)
        self.content_limit = Limiter(max(0.75, config.market_interval))
        self.common_limit = Limiter(1)
        self.catalog_cache = None

    def clean(self, value):
        if isinstance(value, dict):
            return {
                self.clean(key): "[MASKED]" if re.search(
                    r"auth|token|secret|cookie|password|api[-_ ]?key|signature", str(key), re.I
                ) else self.clean(item)
                for key, item in value.items()
            }
        if isinstance(value, list):
            return [self.clean(item) for item in value]
        if isinstance(value, str):
            value = value.replace(self.config.token, "[MASKED]")
            return re.sub(
                r"(?i)(authorization|cookie|password|token|api[-_ ]?key|secret)(\s*[:=]\s*).+",
                r"\1\2[MASKED]", value,
            )
        return value

    def record(self, **event):
        self.log.info(json.dumps(self.clean(event), ensure_ascii=False))

    def request(self, base, limiter, method, path, expected, guard, payload=None):
        limiter.wait(guard, self.config.max_retry_wait)
        reference = uuid.uuid4().hex
        headers = {"Authorization": self.config.token, "X-Request-ID": reference}
        data = None
        if payload is not None:
            headers["Content-Type"] = "application/json"
            data = json.dumps(payload).encode()
        request = urllib.request.Request(base + path, data=data, headers=headers, method=method)
        self.record(event="request", request_id=reference, method=method,
                    url=request.full_url, headers=headers, body=payload)
        guard()
        started = time.monotonic()
        try:
            try:
                response = self.opener.open(request, timeout=self.config.timeout)
            except urllib.error.HTTPError as error:
                response = error
            with response:
                status = response.code
                response_headers = response.headers
                limiter.observe(status, response_headers)
                raw = response.read()
        except (OSError, http.client.HTTPException) as exc:
            self.record(event="network_error", request_id=reference, error=str(exc))
            raise APIError(path, None, reference, ambiguous=method == "PUT") from exc

        body = raw.decode("utf-8", errors="replace")
        if raw:
            try:
                body = json.loads(raw)
            except (ValueError, UnicodeError):
                pass
        self.record(event="response", request_id=reference, status=status,
                    elapsed_ms=round((time.monotonic() - started) * 1000),
                    headers=dict(response_headers.items()), body=body)
        server_reference = response_headers.get("X-Request-ID")
        if not server_reference and isinstance(body, dict):
            server_reference = body.get("requestId")
        if isinstance(server_reference, str):
            reference = f"{reference} / WB {self.clean(server_reference)[:128]}"
        if status != expected:
            raise APIError(path, status, reference, body,
                           ambiguous=method == "PUT" and (status == 408 or status >= 500))
        return body, reference

    def retry_delay(self, limiter, attempt):
        limiter.defer(0.5 * (2 ** attempt) + random.uniform(0, 0.15))
        return limiter.next_at - time.monotonic() <= self.config.max_retry_wait

    def read(self, base, limiter, method, path, guard, payload=None):
        for attempt in range(self.ATTEMPTS):
            try:
                return self.request(base, limiter, method, path, 200, guard, payload)[0]
            except APIError as exc:
                if attempt + 1 == self.ATTEMPTS or not exc.transient:
                    raise
                if not self.retry_delay(limiter, attempt):
                    raise

    def seller(self, guard):
        try:
            data = self.read(self.config.common_url, self.common_limit,
                             "GET", "/api/v1/seller-info", guard)
        except APIError as exc:
            if exc.status not in (404, 501):
                raise
            self.record(event="seller_info_unavailable", status=exc.status)
            return "token-fingerprint:" + sha256(self.config.token.encode()).hexdigest()
        if not isinstance(data, dict) or not isinstance(data.get("sid"), str) or not data["sid"]:
            raise ContractError("В ответе Common API отсутствует sid продавца.")
        return data["sid"]

    def warehouse(self, guard):
        entries = self.read(self.config.market_url, self.market_limit,
                            "GET", "/api/v3/warehouses", guard)
        if not isinstance(entries, list) or not all(isinstance(item, dict) for item in entries):
            raise ContractError("Ответ API складов должен быть списком объектов.")
        ids = {
            entry["id"] for entry in entries
            if type(entry.get("id")) is int and entry["id"] > 0
            and entry.get("deliveryType", 1) == 1
            and not entry.get("isDeleting") and not entry.get("isProcessing")
        }
        requested = self.config.warehouse_id
        if requested is not None:
            if requested in ids:
                return requested
            raise ContractError("WB_WAREHOUSE_ID не найден среди доступных складов FBS.")
        if len(ids) != 1:
            raise ContractError(f"Доступные склады FBS: {sorted(ids)}. Укажите WB_WAREHOUSE_ID.")
        return ids.pop()

    def catalog(self, guard):
        if self.catalog_cache and time.monotonic() < self.catalog_cache[0]:
            return self.catalog_cache[1]
        cursor = {"limit": 100}
        visited = set()
        by_barcode = {}
        while True:
            result = self.read(self.config.content_url, self.content_limit, "POST",
                               "/content/v2/get/cards/list", guard, {
                                   "settings": {"cursor": cursor, "sort": {"ascending": True},
                                                "filter": {"withPhoto": -1}}
                               })
            if not isinstance(result, dict):
                raise ContractError("Некорректный ответ Content API.")
            cards, next_cursor = result.get("cards"), result.get("cursor")
            if not isinstance(cards, list) or not isinstance(next_cursor, dict):
                raise ContractError("В ответе Content API отсутствуют cards или cursor.")
            for card in cards:
                if not isinstance(card, dict) or not isinstance(card.get("sizes"), list):
                    raise ContractError("В карточке отсутствует массив sizes.")
                for size in card["sizes"]:
                    if not isinstance(size, dict):
                        raise ContractError("Некорректный элемент sizes.")
                    size_id, skus = size.get("chrtID"), size.get("skus")
                    if (type(size_id) is not int or size_id <= 0 or not isinstance(skus, list)
                            or not all(isinstance(sku, str) and sku for sku in skus)):
                        raise ContractError("Некорректные chrtID или skus в карточке.")
                    for barcode in skus:
                        by_barcode.setdefault(barcode, set()).add(size_id)
            total = next_cursor.get("total")
            if type(total) is not int or not 0 <= total <= cursor["limit"] or total != len(cards):
                raise ContractError("Некорректный cursor.total в ответе Content API.")
            if total < cursor["limit"]:
                break
            marker = (next_cursor.get("updatedAt"), next_cursor.get("nmID"))
            if not isinstance(marker[0], str) or type(marker[1]) is not int or marker in visited:
                raise ContractError("Курсор Content API не продвигается.")
            visited.add(marker)
            cursor = {"limit": 100, "updatedAt": marker[0], "nmID": marker[1]}
        self.catalog_cache = (time.monotonic() + self.config.catalog_ttl, by_barcode)
        return by_barcode

    def stocks(self, warehouse, ids, guard):
        data = self.read(self.config.market_url, self.market_limit, "POST",
                         f"/api/v3/stocks/{warehouse}", guard, {"chrtIds": list(ids)})
        if not isinstance(data, dict) or not isinstance(data.get("stocks"), list):
            raise ContractError("В ответе Marketplace API отсутствует массив stocks.")
        amounts = {}
        expected = set(ids)
        for row in data["stocks"]:
            if not isinstance(row, dict):
                raise ContractError("Некорректная запись stocks.")
            size_id, amount = row.get("chrtId"), row.get("amount")
            if (type(size_id) is not int or size_id not in expected or size_id in amounts
                    or type(amount) is not int or amount < 0):
                raise ContractError("Некорректные chrtId или amount в ответе Marketplace API.")
            amounts[size_id] = amount
        return amounts

    def update(self, warehouse, positions, guard):
        return self.request(
            self.config.market_url, self.market_limit, "PUT", f"/api/v3/stocks/{warehouse}",
            204, guard, {"stocks": [{"chrtId": key, "amount": position.amount}
                                    for key, position in positions.items()]},
        )[1]
