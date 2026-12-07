import json
from html import escape
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer


def page(status):
    last = status["last"]
    active = status["active"]
    title = "Остатки FBS"
    phase = escape(active["phase"]) if active else "Ожидание следующего прохода"
    summary = "<p>Завершённых проходов пока нет.</p>"
    errors = ""
    if last:
        outcomes = {"success": "Успешно", "failed": "Ошибка", "partial": "Частично",
                    "superseded": "Поступила новая выгрузка"}
        outcome = outcomes[last["status"]]
        confirmed = last["updated"] + last["unchanged"]
        ago = escape(last["finished"])
        scope = escape(str(last["warehouse"] or "—"))
        summary = f"""
        <p>Последний проход завершён <time datetime="{ago}">{ago}</time> · {outcome} · Склад {scope}</p>
        <dl><div><dt>Обновлено и сверено</dt><dd>{last['updated']}</dd></div>
        <div><dt>Уже совпадало</dt><dd>{last['unchanged']}</dd></div>
        <div><dt>Подтверждено из запланированных</dt><dd>{confirmed} / {last['planned']}</dd></div>
        <div><dt>Ошибки</dt><dd>{len(last['issues'])}</dd></div></dl>"""
        if last["dry_run"]:
            summary += "<p>Проверочный проход без записи.</p>"
        rows = []
        for issue in last["issues"]:
            place = ", ".join(map(str, issue["lines"])) or "—"
            cells = (issue["barcode"], place, issue["size_id"], issue["expected"],
                     issue["actual"], issue["message"])
            rows.append("<tr>" + "".join(
                f"<td>{escape(str(value)) if value is not None else '—'}</td>" for value in cells
            ) + "</tr>")
        if rows:
            errors = """<section aria-label="Ошибки"><table><thead><tr><th>Баркод</th>
              <th>Строки CSV</th><th>chrtId</th><th>Ожидалось</th><th>Фактически</th><th>Ошибка</th>
              </tr></thead><tbody>""" + "".join(rows) + "</tbody></table></section>"
    return f"""<!doctype html>
<html lang="ru"><head><meta charset="utf-8"><meta name="viewport" content="width=device-width">
<meta http-equiv="refresh" content="5"><title>{title}</title>
<style>
body{{font:16px/1.5 system-ui,sans-serif;background:#f4f6fa;color:#172135;margin:0}}
main{{max-width:68rem;margin:auto;padding:2rem 1rem}}
h1{{font-size:clamp(2rem,4vw,3rem);margin:.2em 0;letter-spacing:-.04em}}
dl{{display:grid;grid-template-columns:repeat(auto-fit,minmax(11rem,1fr));gap:.75rem}}
dl div,section{{background:#fff;border:1px solid #d5deeb;border-radius:.75rem;padding:1rem}}
dd{{margin:0;color:#174984;font-size:1.75rem;font-variant-numeric:tabular-nums}}
section{{overflow:auto}}table{{border-collapse:collapse;width:100%;text-align:left}}
th,td{{padding:.5rem;border-bottom:1px solid #d5deeb;vertical-align:top}}
</style></head><body><main><h1>{title}</h1><p>{phase}</p>{summary}{errors}</main></body></html>"""


def serve(port, state):
    class Handler(BaseHTTPRequestHandler):
        def do_GET(self):
            if self.path not in ("/", "/api/status"):
                self.send_error(404)
                return
            status = state.status()
            if self.path == "/api/status":
                content_type = "application/json"
                body = json.dumps(status, ensure_ascii=False)
            else:
                content_type = "text/html"
                body = page(status)
            data = body.encode()
            self.send_response(200)
            self.send_header("Content-Type", content_type + "; charset=utf-8")
            self.send_header("Content-Length", str(len(data)))
            self.send_header("Cache-Control", "no-store")
            self.send_header("X-Content-Type-Options", "nosniff")
            self.end_headers()
            self.wfile.write(data)

        def log_message(self, *_):
            pass

    return ThreadingHTTPServer(("127.0.0.1", port), Handler)
