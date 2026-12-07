import csv
import hashlib
import io
import re
import stat
import time
from collections import defaultdict
from dataclasses import dataclass
from pathlib import Path


class FeedError(Exception):
    pass


class Superseded(Exception):
    pass


@dataclass(frozen=True)
class Issue:
    code: str
    message: str
    barcode: str | None = None
    lines: tuple[int, ...] = ()
    size_id: int | None = None
    expected: int | None = None
    actual: int | None = None


@dataclass(frozen=True)
class Position:
    amount: int
    barcodes: tuple[str, ...]
    lines: tuple[int, ...] = ()


@dataclass
class Feed:
    rows: int
    values: dict[str, int]
    lines: dict[str, tuple[int, ...]]
    issues: list[Issue]


def parse_csv(data: bytes) -> Feed:
    if not data:
        return Feed(0, {}, {}, [])
    amounts = defaultdict(list)
    lines = defaultdict(list)
    issues = []
    rows = 0
    try:
        content = data.decode("utf-8-sig")
        if "\x00" in content:
            raise FeedError("CSV содержит нулевой байт.")
        reader = csv.reader(io.StringIO(content, newline=""), delimiter=";", strict=True)
        if next(reader, None) != ["баркод", "остаток"]:
            raise FeedError("Ожидается заголовок баркод;остаток в UTF-8.")
        while True:
            line = reader.line_num + 1
            row = next(reader, None)
            if row is None:
                break
            if len(row) != 2 or not re.fullmatch(r"[0-9]{1,128}", row[0]):
                raise FeedError(f"Строка {line}: ожидаются две колонки и числовой баркод.")
            barcode, value = row
            rows += 1
            lines[barcode].append(line)
            # Bound conversion even on Python builds that allow arbitrarily large integers.
            if re.fullmatch(r"[0-9]{1,10}", value) and int(value) <= 2_147_483_647:
                amounts[barcode].append(int(value))
            else:
                issues.append(Issue("invalid_amount", "Ожидается целое количество от 0 до 2147483647.",
                                    barcode, (line,)))
    except (UnicodeError, csv.Error) as exc:
        raise FeedError("Повреждён CSV или кодировка отличается от UTF-8.") from exc

    values = {}
    for barcode, barcode_lines in lines.items():
        candidates = set(amounts[barcode])
        if len(candidates) > 1:
            issues.append(Issue("duplicate_conflict", f"Разные количества: {sorted(candidates)}.",
                                barcode, tuple(barcode_lines)))
        elif len(amounts[barcode]) == len(barcode_lines):
            values[barcode] = candidates.pop()
    return Feed(rows, values, {key: tuple(value) for key, value in lines.items()}, issues)


class Snapshot:
    MAX_BYTES = 16 * 1024 * 1024

    def __init__(self, path: Path, settle: float):
        self.path = path
        self.settle = settle

    @staticmethod
    def signature(info):
        return info.st_dev, info.st_ino, info.st_size, info.st_mtime_ns, info.st_ctime_ns

    def read(self):
        try:
            before = self.path.stat()
        except FileNotFoundError:
            if not self.path.parent.is_dir():
                raise FeedError("Каталог обмена недоступен.")
            return None, None
        except OSError as exc:
            raise FeedError("Не удалось проверить файл выгрузки.") from exc
        if not stat.S_ISREG(before.st_mode) or before.st_size > self.MAX_BYTES:
            raise FeedError("Выгрузка должна быть обычным файлом размером не более 16 МиБ.")
        try:
            with self.path.open("rb") as stream:
                data = stream.read(self.MAX_BYTES + 1)
            after = self.path.stat()
        except FileNotFoundError as exc:
            raise Superseded("Файл заменён во время чтения.") from exc
        except OSError as exc:
            raise FeedError("Не удалось прочитать файл выгрузки.") from exc
        signature = self.signature(before)
        if signature != self.signature(after) or len(data) != before.st_size:
            raise Superseded("Файл изменился во время чтения.")
        return data, (signature, hashlib.sha256(data).digest())

    def capture(self):
        _, version = self.read()
        time.sleep(self.settle)
        data, confirmed = self.read()
        if confirmed != version:
            raise Superseded("Выгрузка ещё меняется.")
        return data, confirmed

    def guard(self, version):
        if self.read()[1] != version:
            raise Superseded("Поступила другая выгрузка. Прежняя очередь остановлена.")
