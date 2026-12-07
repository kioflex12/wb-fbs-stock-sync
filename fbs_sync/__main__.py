import argparse
import json
import logging
import math
import os
import sys
from dataclasses import asdict, dataclass, field
from logging.handlers import RotatingFileHandler
from pathlib import Path
from threading import Thread
from urllib.parse import urlsplit

from .service import Pass, State, exclusive, periodic
from .status import serve
from .wb import WB


def url(name, default):
    value = os.getenv(name, default).rstrip("/")
    parts = urlsplit(value)
    if (not parts.hostname or parts.path or parts.username is not None
            or parts.query or parts.fragment or (
                parts.scheme != "https"
                and (parts.scheme != "http" or parts.hostname not in ("127.0.0.1", "localhost", "::1"))
            )):
        raise ValueError(f"{name} должен содержать HTTPS-адрес API или локальный HTTP-адрес.")
    _ = parts.port
    return value


def number(name, default, low, high, cast=float):
    try:
        value = cast(os.getenv(name, default))
        if math.isfinite(value) and low <= value <= high:
            return value
    except (ValueError, OverflowError):
        pass
    raise ValueError(f"{name}: ожидается число от {low} до {high}.")


@dataclass(frozen=True)
class Config:
    token: str = field(repr=False)
    content_url: str
    market_url: str
    common_url: str
    csv_path: Path
    state_dir: Path
    warehouse_id: int | None
    port: int
    full_snapshot: bool
    poll_seconds: float
    market_interval: float
    settle: float
    timeout: float
    catalog_ttl: float
    batch_size: int
    max_retry_wait: float

    @classmethod
    def environment(cls):
        token = os.getenv("WB_API_TOKEN", "").strip()
        if not token or not token.isascii() or any(character.isspace() for character in token):
            raise ValueError("Задайте WB_API_TOKEN в окружении процесса.")
        full = os.getenv("WB_FULL_SNAPSHOT", "0")
        if full not in ("0", "1"):
            raise ValueError("WB_FULL_SNAPSHOT принимает 0 или 1.")
        return cls(
            token,
            url("WB_CONTENT_API_URL", "https://content-api.essentq.ru"),
            url("WB_MARKETPLACE_API_URL", "https://marketplace-api.essentq.ru"),
            url("WB_COMMON_API_URL", "https://common-api.essentq.ru"),
            Path(os.getenv("WB_CSV_PATH", "exchange/stocks.csv")).absolute(),
            Path(os.getenv("WB_STATE_DIR", "var")).resolve(),
            number("WB_WAREHOUSE_ID", 0, 0, 2**63 - 1, int) or None,
            number("WB_STATUS_PORT", 8080, 1, 65535, int),
            full == "1",
            number("WB_POLL_SECONDS", 60, 1, 3600),
            number("WB_MARKET_INTERVAL", 1, 0.2, 60),
            number("WB_SETTLE_SECONDS", 1, 0.05, 60),
            number("WB_HTTP_TIMEOUT", 10, 0.1, 60),
            number("WB_CATALOG_TTL", 300, 0, 86400),
            number("WB_BATCH_SIZE", 1000, 1, 1000, int),
            number("WB_MAX_RETRY_WAIT", 60, 0, 300),
        )


def audit(path):
    logger = logging.Logger("wb", logging.INFO)
    handler = RotatingFileHandler(path, encoding="utf-8", maxBytes=8 * 1024 * 1024, backupCount=4)
    handler.setFormatter(logging.Formatter('{"logged_at":"%(asctime)s","data":%(message)s}'))
    logger.addHandler(handler)
    return logger


def main(argv=None):
    parser = argparse.ArgumentParser(description="Синхронизация остатков FBS из CSV.")
    parser.add_argument("--once", action="store_true", help="выполнить один проход")
    parser.add_argument("--dry-run", action="store_true", help="сверить без отправки остатков")
    parser.add_argument("--barcode", action="append", help="ограничить проход указанным баркодом")
    parser.add_argument("--confirm-empty", action="store_true",
                        help="при пустой выгрузке обнулить только управляемые позиции")
    args = parser.parse_args(argv)
    if not args.once and (args.barcode or args.confirm_empty or args.dry_run):
        parser.error("--barcode, --confirm-empty и --dry-run требуют --once")
    if args.barcode and args.confirm_empty:
        parser.error("--barcode и --confirm-empty взаимоисключающие")
    try:
        config = Config.environment()
        config.state_dir.mkdir(parents=True, exist_ok=True)
        with exclusive(config.state_dir):
            state = State(config.state_dir / "state.sqlite3")
            logger = audit(config.state_dir / "wb.log")
            wb = WB(config, logger)

            def make_pass():
                return Pass(config, wb, state, dry_run=args.dry_run,
                            confirm_empty=args.confirm_empty, selected=set(args.barcode or []) or None)

            try:
                if args.once:
                    report = make_pass().run()
                    print(json.dumps(asdict(report), ensure_ascii=False))
                    return 0 if report.status == "success" else 1
                with serve(config.port, state) as server:
                    worker = Thread(target=server.serve_forever, daemon=True)
                    worker.start()
                    print(f"Страница состояния: http://127.0.0.1:{config.port}/", flush=True)
                    try:
                        periodic(config, make_pass)
                    finally:
                        server.shutdown()
                        worker.join()
            finally:
                for handler in logger.handlers:
                    handler.close()
                state.db.close()
    except KeyboardInterrupt:
        return 130
    except (ValueError, OSError, RuntimeError) as exc:
        print(f"Ошибка запуска: {exc}", file=sys.stderr)
        return 2
    return 0


if __name__ == "__main__":
    sys.stdout.reconfigure(encoding="utf-8")
    sys.stderr.reconfigure(encoding="utf-8")
    raise SystemExit(main())
