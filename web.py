#!/usr/bin/env python3
# веб-панель трекера. переписана с нуля: надёжный парсинг тела, чёткий auth-флоу.
# порт 8130, пароль из env TRACKER_PASS.

import os
import sqlite3
import secrets
import json as _json
from datetime import datetime, timedelta, timezone
from functools import wraps
from flask import send_file, Flask, request, jsonify, g, session, render_template, redirect, url_for

BASE = os.path.dirname(os.path.abspath(__file__))
DB_PATH = os.environ.get("TRACKER_DB", os.path.join(BASE, "data", "tracker.db"))
PASSWORD = os.environ.get("TRACKER_PASS", "")
SECRET = os.environ.get("TRACKER_SECRET", "")
PORT = int(os.environ.get("TRACKER_PORT", "8130"))

app = Flask(__name__)
app.secret_key = SECRET or secrets.token_hex(32)
app.config.update(
    SESSION_COOKIE_HTTPONLY=True,
    SESSION_COOKIE_SAMESITE="Lax",
    SESSION_COOKIE_NAME="tracker_session",
    PERMANENT_SESSION_LIFETIME=timedelta(days=30),
)

KST = timezone(timedelta(hours=7))  # кемерово


def db():
    if "db" not in g:
        g.db = sqlite3.connect(DB_PATH, timeout=15)
        g.db.row_factory = sqlite3.Row
        g.db.execute("PRAGMA journal_mode=WAL")
    return g.db


@app.teardown_appcontext
def close_db(exc):
    d = g.pop("db", None)
    if d is not None:
        d.close()


def login_required(fn):
    @wraps(fn)
    def wrapper(*a, **kw):
        if not session.get("ok"):
            if request.path.startswith("/api/"):
                return jsonify({"error": "unauthorized"}), 401
            return redirect("/login")
        return fn(*a, **kw)
    return wrapper


def body_json():
    """надёжный парсинг тела запроса. request.get_json в этом окружении ненадёжен."""
    raw = request.get_data(cache=True, as_text=True) or ""
    try:
        return _json.loads(raw or "{}")
    except Exception:
        return {}


# ---------------- страницы ----------------

@app.route("/")
@app.route("/login")
def index():
    # spa без jinja: отдаём файл как есть, авторизацию решает js через /api/state
    return send_file(os.path.join(os.path.dirname(os.path.abspath(__file__)), "templates", "app.html"))


@app.route("/logout")
def logout():
    session.clear()
    return redirect("/login")


# ---------------- api ----------------

@app.route("/api/auth", methods=["POST"])
def auth():
    data = body_json()
    pw = str(data.get("password") or "")
    if PASSWORD and pw == PASSWORD:
        session.clear()
        session["ok"] = True
        session.permanent = True
        return jsonify({"ok": True}), 200
    return jsonify({"ok": False, "error": "wrong password"}), 401


@app.route("/api/state")
@login_required
def state():
    d = db()
    targets = d.execute("SELECT tg_id, display, added_at FROM targets ORDER BY added_at").fetchall()
    out = []
    week_ago = (datetime.now(timezone.utc) - timedelta(days=7)).strftime("%Y-%m-%dT%H:%M:%SZ")
    for t in targets:
        uid = t["tg_id"]
        last = d.execute("SELECT start, end, seconds FROM sessions WHERE tg_id=? AND start IS NOT NULL ORDER BY id DESC LIMIT 1", (uid,)).fetchone()
        # открытая сессия (end IS NULL) могла быть с NULL start у recovery, для online_now смотрим без фильтра
        live = d.execute("SELECT end FROM sessions WHERE tg_id=? AND end IS NULL ORDER BY id DESC LIMIT 1", (uid,)).fetchone()
        agg = d.execute("SELECT COALESCE(SUM(seconds),0) AS total, COUNT(*) AS cnt FROM sessions "
                        "WHERE tg_id=? AND start >= ? AND seconds IS NOT NULL", (uid, week_ago)).fetchone()
        rows = d.execute("SELECT start, end, seconds FROM sessions WHERE tg_id=? AND start IS NOT NULL ORDER BY id DESC LIMIT 30", (uid,)).fetchall()
        sessions = [{"start": iso_to_kst(r["start"]), "end": iso_to_kst(r["end"]), "dur": fmt_secs(r["seconds"])} for r in rows]
        out.append({
            "tg_id": uid,
            "display": t["display"] or str(uid),
            "added": iso_to_kst(t["added_at"]),
            "online_now": live is not None,
            "last_session": {"start": iso_to_kst(last["start"]), "end": iso_to_kst(last["end"]), "dur": fmt_secs(last["seconds"])} if last else None,
            "week_total": fmt_secs(agg["total"]),
            "week_sessions": agg["cnt"],
            "sessions": sessions,
        })
    return jsonify({"targets": out})


@app.route("/api/targets", methods=["POST"])
@login_required
def add_target():
    data = body_json()
    raw = str(data.get("id") or "").strip()
    if not raw:
        return jsonify({"error": "пусто"}), 400
    rid = raw.lstrip("@")
    if rid.startswith("https://t.me/"):
        rid = rid.split("https://t.me/", 1)[1].split("/")[0].strip("/")
    if not rid:
        return jsonify({"error": "не похоже на id или username"}), 400
    d = db()
    try:
        if rid.isdigit():
            d.execute("INSERT OR IGNORE INTO targets (tg_id, display, added_at) VALUES (?,?,?)",
                      (int(rid), str(data.get("display") or rid), datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")))
            resolved_later = False
        else:
            # username: targets.tg_id это INTEGER PRIMARY KEY, строка туда не лезет.
            # кладём в pending_targets, демон резолвит get_entity и переносит в targets
            d.execute("CREATE TABLE IF NOT EXISTS pending_targets (username TEXT PRIMARY KEY, display TEXT, added_at TEXT)")
            d.execute("INSERT OR IGNORE INTO pending_targets (username, display, added_at) VALUES (?,?,?)",
                      (rid.lower(), str(data.get("display") or rid), datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")))
            resolved_later = True
        d.commit()
    finally:
        d.close()
    return jsonify({"ok": True, "resolved_later": resolved_later})


@app.route("/avatar/<int:uid>")
@login_required
def avatar(uid):
    path = os.path.join(BASE, "data", "avatars", f"{uid}.jpg")
    if not os.path.exists(path):
        return "", 404
    resp = send_file(path, mimetype="image/jpeg")
    # аватарки меняются раз в 12ч, кэш на 10 минут чтобы живо подхватывались
    resp.headers["Cache-Control"] = "private, max-age=600"
    return resp


@app.route("/api/logs")
@login_required
def logs_api():
    """полная лента событий: кто когда заходил/выходил, свежее сверху"""
    d = db()
    try:
        limit = min(int(request.args.get("limit", "300")), 1000)
        rows = d.execute(
            "SELECT e.kind, e.at, e.tg_id, COALESCE(t.display, CAST(e.tg_id AS TEXT)) AS display "
            "FROM events_log e LEFT JOIN targets t ON t.tg_id = e.tg_id "
            "ORDER BY e.id DESC LIMIT ?", (limit,)).fetchall()
        return jsonify({"events": [{"kind": r["kind"], "at": iso_to_kst(r["at"]), "tg_id": r["tg_id"], "display": r["display"]} for r in rows]})
    finally:
        d.close()


@app.route("/api/rename", methods=["POST"])
@login_required
def rename_target():
    data = body_json()
    rid = data.get("id")
    name = str(data.get("display") or "").strip()[:64]
    if rid is None or not name:
        return jsonify({"error": "пусто"}), 400
    d = db()
    try:
        cur = d.execute("UPDATE targets SET display=? WHERE tg_id=?", (name, rid))
        d.commit()
        if cur.rowcount == 0:
            return jsonify({"error": "не найден"}), 404
    finally:
        d.close()
    return jsonify({"ok": True})


@app.route("/api/stats/<int:uid>")
@login_required
def stats(uid):
    """полная статистика для модалки: 30 дней по дням + все сессии"""
    d = db()
    try:
        t = d.execute("SELECT tg_id, display, added_at FROM targets WHERE tg_id=?", (uid,)).fetchone()
        if not t:
            return jsonify({"error": "не найден"}), 404
        days = d.execute("SELECT substr(start,1,10) AS day, SUM(seconds) AS total, COUNT(*) AS cnt "
                         "FROM sessions WHERE tg_id=? AND seconds IS NOT NULL AND start >= ? "
                         "GROUP BY substr(start,1,10) ORDER BY day", (uid, (datetime.now(timezone.utc)-timedelta(days=30)).strftime("%Y-%m-%dT%H:%M:%SZ"))).fetchall()
        rows = d.execute("SELECT start, end, seconds FROM sessions WHERE tg_id=? AND start IS NOT NULL ORDER BY id DESC LIMIT 200", (uid,)).fetchall()
        total = d.execute("SELECT COALESCE(SUM(seconds),0) AS s, COUNT(*) AS c FROM sessions WHERE tg_id=? AND seconds IS NOT NULL", (uid,)).fetchone()
        day_map = {r["day"]: {"total": r["total"], "cnt": r["cnt"]} for r in days}
        # заполняем 30 дней подряд нулями где нет сессий
        series = []
        base = datetime.now(timezone.utc).replace(tzinfo=None)
        for i in range(29, -1, -1):
            day = (base - timedelta(days=i)).strftime("%Y-%m-%d")
            v = day_map.get(day)
            series.append({"day": day, "total": v["total"] if v else 0, "cnt": v["cnt"] if v else 0})
        sessions = [{"start": iso_to_kst(r["start"]), "end": iso_to_kst(r["end"]), "dur": fmt_secs(r["seconds"]), "secs": r["seconds"]} for r in rows]
        # 24 часа по часам: сумма секунд онлайна попавших в час + заходы
        hourly = [0] * 24
        hcnt = [0] * 24
        for r in d.execute("SELECT start, end, seconds FROM sessions WHERE tg_id=? AND start >= ? AND seconds IS NOT NULL",
                           (uid, (datetime.now(timezone.utc)-timedelta(days=1)).strftime("%Y-%m-%dT%H:%M:%SZ"))).fetchall():
            try:
                st = datetime.strptime(r["start"], "%Y-%m-%dT%H:%M:%SZ").replace(tzinfo=timezone.utc)
                en = datetime.strptime(r["end"], "%Y-%m-%dT%H:%M:%SZ").replace(tzinfo=timezone.utc) if r["end"] else datetime.now(timezone.utc)
            except (ValueError, TypeError):
                continue
            # раскидываем сессию по часам (КСТ по KST смещению отображаем)
            cur = st
            while cur < en:
                nxt = (cur.replace(minute=0, second=0, microsecond=0) + timedelta(hours=1))
                seg = (min(nxt, en) - cur).total_seconds()
                h = cur.astimezone(KST).hour
                hourly[h] += int(seg)
                cur = nxt
            hcnt[st.astimezone(KST).hour] += 1
        return jsonify({
            "tg_id": uid,
            "display": t["display"] or str(uid),
            "added": iso_to_kst(t["added_at"]),
            "total": fmt_secs(total["s"]), "total_cnt": total["c"],
            "series": series,
            "hourly": hourly, "hourly_cnt": hcnt,
            "sessions": sessions,
        })
    finally:
        d.close()


@app.route("/api/targets", methods=["DELETE"])
@login_required
def del_target():
    data = body_json()
    rid = data.get("id")
    if rid is None:
        return jsonify({"error": "пусто"}), 400
    d = db()
    try:
        d.execute("DELETE FROM targets WHERE tg_id=?", (rid,))
        d.commit()
    finally:
        d.close()
    return jsonify({"ok": True})


# ---------------- helpers ----------------

def iso_to_kst(s):
    if not s:
        return None
    try:
        dt = datetime.strptime(s, "%Y-%m-%dT%H:%M:%SZ").replace(tzinfo=timezone.utc)
        return dt.astimezone(KST).strftime("%d.%m %H:%M")
    except ValueError:
        return s


def fmt_secs(n):
    if n is None:
        return "?"
    h, rem = divmod(n, 3600)
    m, s = divmod(rem, 60)
    if h:
        return f"{h}ч {m}м"
    if m:
        return f"{m}м {s}с"
    return f"{s}с"


if __name__ == "__main__":
    app.run(host="127.0.0.1", port=PORT, debug=False)
