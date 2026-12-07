import json
import os
import sqlite3
import time
from collections import defaultdict
from contextlib import contextmanager
from dataclasses import asdict, dataclass, field
from datetime import datetime
from threading import Lock

from .feed import FeedError, Issue, Position, Snapshot, Superseded, parse_csv
from .wb import APIError, ContractError


def now():
    return datetime.now().astimezone().isoformat(timespec="seconds")


@contextmanager
def exclusive(state_dir):
    with (state_dir / "service.lock").open("a+b") as lock:
        lock.seek(0)
        try:
            if os.name == "nt":
                import msvcrt
                msvcrt.locking(lock.fileno(), msvcrt.LK_NBLCK, 1)
            else:
                import fcntl
                fcntl.flock(lock.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
        except OSError as exc:
            raise RuntimeError("Эта папка состояния уже используется другим экземпляром.") from exc
        yield


class State:
    def __init__(self, path):
        self.db = sqlite3.connect(path)
        self.db.executescript("""
            CREATE TABLE IF NOT EXISTS managed (
                scope TEXT NOT NULL, size_id TEXT NOT NULL, barcodes TEXT NOT NULL,
                PRIMARY KEY (scope, size_id)
            );
            CREATE TABLE IF NOT EXISTS last_pass (
                id INTEGER PRIMARY KEY CHECK (id = 1), report TEXT NOT NULL
            );
        """)
        previous = self.db.execute("SELECT report FROM last_pass WHERE id = 1").fetchone()
        self.last = json.loads(previous[0]) if previous else None
        self.active = None
        self.lock = Lock()

    def managed(self, scope):
        return {int(key): tuple(json.loads(codes)) for key, codes in self.db.execute(
            "SELECT size_id, barcodes FROM managed WHERE scope = ?", (scope,)
        )}

    def remember(self, scope, positions):
        with self.db:
            self.db.executemany("INSERT OR REPLACE INTO managed VALUES (?, ?, ?)", (
                (scope, str(key), json.dumps(position.barcodes)) for key, position in positions.items()
            ))

    def phase(self, phase, started):
        with self.lock:
            self.active = {"phase": phase, "started": started}

    def finish(self, report):
        value = asdict(report)
        with self.db:
            self.db.execute("INSERT OR REPLACE INTO last_pass VALUES (1, ?)",
                            (json.dumps(value, ensure_ascii=False),))
        with self.lock:
            self.last, self.active = value, None

    def status(self):
        with self.lock:
            return {"active": self.active, "last": self.last}


@dataclass
class Report:
    started: str = field(default_factory=now)
    finished: str | None = None
    status: str = "success"
    warehouse: int | None = None
    rows: int = 0
    planned: int = 0
    unchanged: int = 0
    updated: int = 0
    missing: int = 0
    dry_run: bool = False
    issues: list[Issue] = field(default_factory=list)


def resolve(feed, index):
    groups = defaultdict(list)
    blocked = set()
    issues = []
    for barcode, lines in feed.lines.items():
        ids = index.get(barcode, set())
        if len(ids) != 1:
            code = "unknown_barcode" if not ids else "ambiguous_barcode"
            message = "В каталоге WB нет баркода." if not ids else f"Несколько chrtID: {sorted(ids)}."
            issues.append(Issue(code, message, barcode, lines))
            blocked.update(ids)
            continue
        key = next(iter(ids))
        if barcode not in feed.values:
            blocked.add(key)
            continue
        groups[key].append((barcode, feed.values[barcode], lines))

    positions = {}
    for key, group in groups.items():
        codes, amounts, row_sets = zip(*group)
        lines = tuple(sorted(line for rows in row_sets for line in rows))
        if key in blocked or len(set(amounts)) != 1:
            issues.append(Issue("size_conflict", "Размер связан с конфликтными строками.",
                                ", ".join(codes), lines, key))
        else:
            positions[key] = Position(amounts[0], codes, lines)
    return positions, issues


def chunks(mapping, size):
    keys = list(mapping)
    for index in range(0, len(keys), size):
        yield {key: mapping[key] for key in keys[index:index + size]}


class Pass:
    def __init__(self, config, wb, state, *, confirm_empty=False, dry_run=False, selected=None):
        self.config = config
        self.wb = wb
        self.state = state
        self.report = Report(dry_run=dry_run)
        self.confirm_empty = confirm_empty
        self.selected = selected
        self.snapshot = Snapshot(config.csv_path, config.settle)
        self.version = None
        self.pending = {}
        self.split_budget = 24

    def guard(self):
        self.snapshot.guard(self.version)

    def phase(self, name):
        self.state.phase(name, self.report.started)

    def issue_position(self, code, message, key, position, actual=None):
        self.report.issues.append(Issue(code, message, ", ".join(position.barcodes),
                                        position.lines, key, position.amount, actual))
        self.pending.pop(key, None)

    def verify(self, positions):
        amounts = self.wb.stocks(self.report.warehouse, positions, self.guard)
        remaining = {}
        for key, position in positions.items():
            if key in amounts and amounts[key] == position.amount:
                self.report.updated += 1
                self.pending.pop(key, None)
            else:
                remaining[key] = position
        return remaining, amounts

    def write(self, positions):
        warehouse = self.report.warehouse
        for attempt in range(self.wb.ATTEMPTS):
            try:
                reference = self.wb.update(warehouse, positions, self.guard)
            except APIError as exc:
                if exc.status in (401, 402, 403, 404) or (
                    exc.status == 400 and not exc.item_rejection
                ):
                    raise
                if exc.ambiguous or exc.item_rejection:
                    positions, actual = self.verify(positions)
                    for key in list(positions):
                        if key not in actual:
                            self.issue_position("unconfirmed", f"WB не вернул остаток. {exc}",
                                                key, positions.pop(key))
                    if not positions:
                        return
                if exc.transient:
                    if (attempt + 1 < self.wb.ATTEMPTS
                            and self.wb.retry_delay(self.wb.market_limit, attempt)):
                        continue
                    # Preserve the shared cooldown for the next scheduled pass.
                    raise
                if exc.item_rejection and len(positions) > 1 and self.split_budget:
                    self.split_budget -= 1
                    for half in chunks(positions, (len(positions) + 1) // 2):
                        self.write(half)
                    return
                for key, position in positions.items():
                    self.issue_position("wb_rejected", str(exc), key, position)
                return

            positions, actual = self.verify(positions)
            for key, position in positions.items():
                self.issue_position("mismatch", f"Остаток после PUT не совпадает. Запрос {reference}.",
                                    key, position, actual.get(key))
            return

    def run(self):
        try:
            self.synchronize()
        except Superseded as exc:
            self.report.status = "superseded"
            self.report.issues.append(Issue("superseded", str(exc)))
        except (FeedError, ContractError, APIError) as exc:
            self.report.status = "failed"
            self.report.issues.append(Issue("pass_failed", str(exc)))
        if self.report.status in ("failed", "superseded"):
            for key, position in list(self.pending.items()):
                self.issue_position("not_confirmed", "Запись не подтверждена до остановки прохода.",
                                    key, position)
        if self.report.issues and self.report.status == "success":
            self.report.status = "partial" if self.report.updated + self.report.unchanged else "failed"
        elif self.report.status == "failed" and self.report.updated + self.report.unchanged:
            self.report.status = "partial"
        self.report.finished = now()
        self.state.finish(self.report)
        self.wb.record(event="pass", **asdict(self.report))
        return self.report

    def synchronize(self):
        self.phase("Чтение выгрузки")
        data, self.version = self.snapshot.capture()
        feed = parse_csv(data or b"")
        self.report.rows = feed.rows
        self.report.issues.extend(feed.issues)
        empty = feed.rows == 0
        if empty and not self.confirm_empty:
            description = "Файл отсутствует." if data is None else "Выгрузка не содержит строк данных."
            raise FeedError(f"{description} Обнуление требует --confirm-empty.")
        if not empty and self.confirm_empty:
            raise FeedError("--confirm-empty применяется только к отсутствующей или пустой выгрузке.")

        self.phase("Получение склада и каталога")
        seller = self.wb.seller(self.guard)
        warehouse = self.wb.warehouse(self.guard)
        self.report.warehouse = warehouse
        scope = json.dumps((self.config.market_url, self.config.content_url, seller, warehouse,
                            str(self.config.csv_path.resolve())))
        index = self.wb.catalog(self.guard)
        positions, issues = resolve(feed, index)
        if any(issue.code == "unknown_barcode" for issue in issues) and self.config.catalog_ttl:
            self.wb.catalog_cache = None
            index = self.wb.catalog(self.guard)
            positions, issues = resolve(feed, index)
        self.report.issues.extend(issues)
        candidates = positions.copy()
        if self.selected is not None:
            candidates = {key: position for key, position in candidates.items()
                          if self.selected.intersection(position.barcodes)}
            missing = self.selected - {code for position in candidates.values() for code in position.barcodes}
            if missing:
                raise FeedError(f"Контрольные баркоды не сопоставлены однозначно: {sorted(missing)}.")
        elif empty or (self.config.full_snapshot and not issues):
            managed = self.state.managed(scope)
            if empty and not managed:
                raise FeedError("Для этой выгрузки и склада ещё нет управляемых позиций.")
            aliases = defaultdict(set)
            for barcode, keys in index.items():
                for key in keys:
                    aliases[key].add(barcode)
            for key, known_codes in managed.items():
                occupied = (aliases[key] | set(known_codes)).intersection(feed.lines)
                if not occupied and any(index.get(code) == {key} for code in known_codes):
                    candidates[key] = Position(0, known_codes)
                    self.report.missing += 1
                elif not occupied:
                    self.report.issues.append(Issue("unverified_managed",
                                                    "Прежняя привязка размера не подтверждена каталогом.",
                                                    ", ".join(known_codes), size_id=key))

        self.report.planned = len(candidates)
        self.pending = candidates.copy()
        for batch in chunks(candidates, self.config.batch_size):
            self.phase("Чтение текущих остатков")
            before = self.wb.stocks(warehouse, batch, self.guard)
            changed = {}
            for key, position in batch.items():
                if key in before and before[key] == position.amount:
                    self.report.unchanged += 1
                    self.pending.pop(key)
                else:
                    changed[key] = position
            self.guard()
            if not self.report.dry_run:
                # Claim only sizes explicitly supplied by the accepted feed. Persist before PUT
                # so a crash after a successful write preserves the scope for later reconciliation.
                self.state.remember(scope, {key: positions[key] for key in batch if key in positions})
                if changed:
                    self.phase("Запись и сверка")
                    self.write(changed)
        self.guard()


def periodic(config, make_pass):
    next_tick = time.monotonic()
    while True:
        report = make_pass().run()
        if report.status == "superseded":
            time.sleep(config.settle)
            continue
        next_tick += config.poll_seconds
        while next_tick <= time.monotonic():
            next_tick += config.poll_seconds
        time.sleep(max(0, next_tick - time.monotonic()))
