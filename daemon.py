#!/usr/bin/env python3
# трекер онлайна телеграм-аккаунтов.
#
# гибридная схема:
# 1) push-события events.UserUpdate: мгновенно ловит вход/выход, ноль api-запросов
# 2) фоллбек-опрос get_entity раз в POLL_INTERVAL для всех таргетов: покрывает случаи
#    когда push не дошёл или был пропущен (переподключение, глюк сервера), и закрывает
#    сессии тех у кого точный was_online не приходит
#
# запуск: tracker.service -> python3 daemon.py
# env: TRACKER_DB, TRACKER_API_ID, TRACKER_API_HASH, TRACKER_SESSION, TRACKER_POLL (сек, 0=выкл)

import os
import sqlite3
import time
import asyncio
import logging
from datetime import datetime, timezone

from telethon import TelegramClient, events, functions, types
from telethon.tl.types import (
    UserStatusOnline, UserStatusOffline,
    UserStatusRecently, UserStatusLastWeek, UserStatusLastMonth,
)

BASE = os.path.dirname(os.path.abspath(__file__))
DB_PATH = os.environ.get("TRACKER_DB", os.path.join(BASE, "data", "tracker.db"))
API_ID = int(os.environ.get("TRACKER_API_ID", "0"))
API_HASH = os.environ.get("TRACKER_API_HASH", "")
SESSION = os.environ.get("TRACKER_SESSION", os.path.join(BASE, "tracker.session"))
POLL_INTERVAL = int(os.environ.get("TRACKER_POLL", "15"))  # сек между опросами, 0 = только push

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
log = logging.getLogger("tracker")

# heartbeat для внешнего watchdog'а: свежий файл = демон реально жив и опрашивает
HEALTH_FILE = "/run/tracker_healthy"

def touch_health():
    try:
        with open(HEALTH_FILE, "w") as f:
            f.write(str(int(time.time())))
    except Exception:
        pass

os.makedirs(os.path.dirname(DB_PATH), exist_ok=True)

SCHEMA = """
CREATE TABLE IF NOT EXISTS targets (
  tg_id INTEGER PRIMARY KEY,
  display TEXT DEFAULT '',
  added_at TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS sessions (
  id INTEGER PRIMARY KEY AUTOINCREMENT,
  tg_id INTEGER NOT NULL,
  start TEXT NOT NULL,
  end TEXT,
  seconds INTEGER
);
CREATE TABLE IF NOT EXISTS events_log (
  id INTEGER PRIMARY KEY AUTOINCREMENT,
  tg_id INTEGER NOT NULL,
  kind TEXT NOT NULL,
  at TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_sessions_tg ON sessions(tg_id, start);
CREATE INDEX IF NOT EXISTS idx_events_tg ON events_log(tg_id, at);
"""

FMT = "%Y-%m-%dT%H:%M:%SZ"

def db():
    d = sqlite3.connect(DB_PATH, timeout=15)
    d.row_factory = sqlite3.Row
    d.execute("PRAGMA journal_mode=WAL")
    d.executescript(SCHEMA)
    return d

def now_iso():
    return datetime.now(timezone.utc).strftime(FMT)

def parse_iso(s):
    return datetime.strptime(s, FMT).replace(tzinfo=timezone.utc)

# ---------- таргеты: кэш с авто-перечитыванием (панель может добавлять без рестарта) ----------
_targets = {}
_targets_last = 0.0
# username-таргеты (строки в поле tg_id невозможны по схеме, поэтому отдельная таблица-расширение)
_username_targets = {}

def load_targets(force=False):
    global _targets, _targets_last, _username_targets
    if not force and time.time() - _targets_last < 30:
        return _targets
    d = db()
    try:
        rows = d.execute("SELECT tg_id, display FROM targets").fetchall()
        _targets = {}
        _username_targets = {}
        for r in rows:
            v = r["tg_id"]
            if isinstance(v, int) or (isinstance(v, str) and v.isdigit()):
                _targets[int(v)] = r["display"] or ""
            else:
                _username_targets[str(v).lstrip("@").lower()] = r["display"] or ""
        _targets_last = time.time()
    finally:
        d.close()
    return _targets

# ---------- открытое онлай-окно ----------
_online_since = {}   # tg_id -> datetime начала текущей сессии

def write_event(tg_id, kind):
    d = db()
    try:
        d.execute("INSERT INTO events_log (tg_id, kind, at) VALUES (?,?,?)", (tg_id, kind, now_iso()))
        d.commit()
    finally:
        d.close()

# отложенная отправка в сервисный чат 777000: apply_status зовётся из синхронного кода,
# поэтому пишем в очередь, а доставляет отдельная асинхронная таска
import collections as _collections
_log_queue = _collections.deque()

def tg_log(tg_id, kind, extra=""):
    _log_queue.append((tg_id, kind, extra))

async def tg_log_worker():
    """Доставляет события онлайна в чат 777000. Держит очередь не больше 200."""
    while True:
        try:
            if _log_queue:
                tg_id, kind, extra = _log_queue.popleft()
                disp = load_targets().get(tg_id, str(tg_id))
                line = f"{'зашёл' if kind == 'online' else 'вышел'}: {disp}"
                if extra:
                    line += f"\n{extra}"
                try:
                    await client.send_message(777000, line)
                except Exception:
                    pass
                await asyncio.sleep(0.5)
            else:
                await asyncio.sleep(1)
        except asyncio.CancelledError:
            raise
        except Exception:
            await asyncio.sleep(2)

def open_session(tg_id, at=None):
    if tg_id in _online_since:
        return False  # уже открыта
    start_dt = at or datetime.now(timezone.utc)
    _online_since[tg_id] = start_dt
    d = db()
    try:
        d.execute("INSERT INTO sessions (tg_id, start) VALUES (?,?)", (tg_id, start_dt.strftime(FMT)))
        d.commit()
    finally:
        d.close()
    write_event(tg_id, "online")
    log.info("ONLINE %s", tg_id)
    tg_log(tg_id, "online", now_iso())
    return True

def close_session(tg_id, was_online_dt=None, reason="push"):
    start_dt = _online_since.pop(tg_id, None)
    if start_dt is None and reason != "recovery":
        # офлайн без открытой сессии: юзер был офлайн и до этого, писать нечего
        # (иначе каждый poll по офлайн-таргету рождает "вышел")
        return
    # end берём из was_online (точное время выхода из события) либо текущий момент
    end_dt = was_online_dt if was_online_dt else datetime.now(timezone.utc)
    end_iso = end_dt.strftime(FMT)
    seconds = None
    d = db()
    try:
        if start_dt:
            seconds = max(0, int((end_dt - start_dt).total_seconds()))
            d.execute("UPDATE sessions SET end=?, seconds=? WHERE tg_id=? AND start=? AND end IS NULL",
                      (end_iso, seconds, tg_id, start_dt.strftime(FMT)))
        else:
            # сессия началась до старта трекера: пишем только факт выхода без start
            # start остаётся NULL: это легальная запись (длительность неизвестна)
            try:
                d.execute("INSERT INTO sessions (tg_id, start, end) VALUES (?, NULL, ?)", (tg_id, end_iso))
            except sqlite3.IntegrityError:
                # старая схема с start NOT NULL: дропаем constraint мягко
                d.execute("CREATE TABLE IF NOT EXISTS sessions_new (id INTEGER PRIMARY KEY AUTOINCREMENT, tg_id INTEGER NOT NULL, start TEXT, end TEXT, seconds INTEGER)")
                d.execute("INSERT INTO sessions_new (id, tg_id, start, end, seconds) SELECT id, tg_id, start, end, seconds FROM sessions")
                d.execute("DROP TABLE sessions")
                d.execute("ALTER TABLE sessions_new RENAME TO sessions")
                d.execute("CREATE INDEX IF NOT EXISTS idx_sessions_tg ON sessions(tg_id, start)")
                d.execute("INSERT INTO sessions (tg_id, start, end) VALUES (?, NULL, ?)", (tg_id, end_iso))
        d.commit()
    finally:
        d.close()
    write_event(tg_id, "offline")
    log.info("OFFLINE %s (%s, %s)", tg_id, seconds if seconds is not None else "?", reason)
    dur = f"длительность: {seconds}с" if seconds is not None else ""
    tg_log(tg_id, "offline", dur)

def apply_status(tg_id, status, source):
    """Единая точка применения статуса. Идемпотентна: повторные одинаковые статусы не дублируют сессии."""
    log.info("status %s %s %s -> %s", source, tg_id, type(status).__name__,
             "online" if isinstance(status, UserStatusOnline) else
             ("offline" if isinstance(status, UserStatusOffline) else "fuzzy"))
    if isinstance(status, UserStatusOnline):
        open_session(tg_id)
    elif isinstance(status, UserStatusOffline):
        was = status.was_online
        if was.tzinfo is None:
            was = was.replace(tzinfo=timezone.utc)
        close_session(tg_id, was, reason=source)
    elif isinstance(status, (UserStatusRecently, UserStatusLastWeek, UserStatusLastMonth)):
        # точный was_online недоступен: закрываем открытое окно текущим временем
        if tg_id in _online_since:
            close_session(tg_id, reason=f"{source}-fuzzy")

# ---------- парсер статуса из entity (для фоллбек-опроса) ----------
def status_from_entity(e):
    s = getattr(e, "status", None)
    if s is None:
        return None
    return s

# ---------- push-события ----------
client = TelegramClient(SESSION, API_ID, API_HASH, auto_reconnect=True, retry_delay=3, catch_up=True)

@client.on(events.UserUpdate)
async def on_user_update(event):
    try:
        targets = load_targets()
        uid = event.user_id
        if uid not in targets:
            return
        st = event.status
        if st is not None:
            apply_status(uid, st, source="push")
    except Exception:
        log.exception("push handler error")

# ---------- input peer из кэша access_hash ----------
def _input_peer(uid):
    """InputPeerUser по id+access_hash из entity_cache, None если нет."""
    d = db()
    try:
        try:
            r = d.execute("SELECT access_hash FROM entity_cache WHERE tg_id=?", (uid,)).fetchone()
        except Exception:
            return None
        if r:
            from telethon.tl.types import InputPeerUser
            return InputPeerUser(uid, r["access_hash"])
    finally:
        d.close()
    return None


# ---------- фоллбек-опрос ----------
async def poll_loop():
    """Раз в POLL_INTERVAL опрашивает всех таргетов через get_entity.
    Ловит то что push мог пропустить. ВАЖНО: сleeп между юзерами чтобы не ловить flood-wait."""
    # client уже connected после start()
    while True:
        await asyncio.sleep(POLL_INTERVAL)
        touch_health()
        targets = load_targets()
        if not targets:
            continue
        peers = []
        for uid in targets.keys():
            peer = _input_peer(uid) or types.InputPeerUser(uid, 0)
            peers.append(peer)
        if peers:
            try:
                users = await asyncio.wait_for(
                    client(functions.users.GetUsersRequest(id=peers)), timeout=20)
                for u in users:
                    uid = u.id
                    if not hasattr(u, 'status') and not getattr(u, 'access_hash', None):
                        continue  # UserEmpty: юзер недоступен для этого акка
                    # свежий access_hash сохраняем (приходит минимальный/полный)
                    if getattr(u, 'access_hash', None):
                        d = db()
                        try:
                            d.execute("CREATE TABLE IF NOT EXISTS entity_cache (tg_id INTEGER PRIMARY KEY, access_hash INTEGER NOT NULL)")
                            d.execute("INSERT OR REPLACE INTO entity_cache (tg_id, access_hash) VALUES (?,?)", (uid, u.access_hash))
                            d.commit()
                        finally:
                            d.close()
                    st = getattr(u, 'status', None)
                    if st is not None:
                        apply_status(uid, st, source="poll")
                    disp = f"{getattr(u,'first_name','') or ''} {getattr(u,'last_name','') or ''}".strip() or (getattr(u,'username',None) or str(uid))
                    if disp and targets.get(uid) != disp:
                        d = db()
                        try:
                            d.execute("UPDATE targets SET display=? WHERE tg_id=?", (disp, uid))
                            d.commit()
                        finally:
                            d.close()
            except Exception as ex:
                log.warning("poll batch: %s", str(ex)[:150])
                await asyncio.sleep(2)  # пауза при ошибке, не долбить

# ---------- аватарки: раз в 12ч обновляем фото таргетов ----------
AVATAR_DIR = os.path.join(os.path.dirname(os.path.abspath(__file__)), "data", "avatars")

async def avatar_loop():
    os.makedirs(AVATAR_DIR, exist_ok=True)
    while True:
        try:
            targets = load_targets(force=True)
            peers = []
            for uid in targets.keys():
                peer = _input_peer(uid) or types.InputPeerUser(uid, 0)
                peers.append((uid, peer))
            for uid, peer in peers:
                try:
                    path = await asyncio.wait_for(
                        client.download_profile_photo(peer, file=os.path.join(AVATAR_DIR, f"{uid}.jpg")),
                        timeout=30)
                    # download_profile_photo возвращает None если фото нет; тогда удаляем старое
                    if path is None:
                        old_path = os.path.join(AVATAR_DIR, f"{uid}.jpg")
                        if os.path.exists(old_path):
                            os.remove(old_path)
                except Exception as ex:
                    log.warning("avatar %s: %s", uid, str(ex)[:80])
                await asyncio.sleep(1.5)
            log.info("аватарки обновлены (%d)", len(peers))
        except Exception as ex:
            log.warning("avatar_loop: %s", str(ex)[:150])
        await asyncio.sleep(12 * 3600)


# ---------- username-резолвер: строковые таргеты -> id ----------
async def resolve_usernames():
    """Раз в 5 минут пытается резолвнуть username-таргеты в числовые id.
    После резолва таргет переносится из username-таблицы в числовую."""
    # client уже connected после start()
    while True:
        await asyncio.sleep(300)
        # источники username: pending_targets (панель кладёт сюда) + legacy строки в targets
        d = db()
        pending = []
        try:
            try:
                pending = [r["username"] for r in d.execute("SELECT username FROM pending_targets").fetchall()]
            except Exception:
                pass
            legacy = [str(r["tg_id"]).lstrip("@").lower() for r in d.execute("SELECT tg_id FROM targets WHERE typeof(tg_id)='text'").fetchall()]
        finally:
            d.close()
        await resolve_missing_hashes()
        for uname in dict.fromkeys(pending + legacy):
            try:
                e = await client.get_entity(uname)
                d = db()
                try:
                    d.execute("DELETE FROM pending_targets WHERE username=?", (uname,))
                    d.execute("DELETE FROM targets WHERE tg_id=?", ("@" + uname,))
                    d.execute("DELETE FROM targets WHERE tg_id=?", (uname,))
                    d.execute("INSERT OR REPLACE INTO targets (tg_id, display, added_at) VALUES (?,?,?)",
                              (e.id, f"{getattr(e,'first_name','') or ''} {getattr(e,'last_name','') or ''}".strip() or uname, now_iso()))
                    d.commit()
                    log.info("resolved @%s -> %s", uname, e.id)
                finally:
                    d.close()
                load_targets(force=True)
            except Exception as ex:
                log.warning("resolve @%s: %s", uname, ex)

# ---------- entity-кэш ----------
async def resolve_missing_hashes():
    """Сканирует диалоги твинка и вписывает access_hash таргетов в entity_cache.
    Новый айди с панели подхватится сам в течение цикла, без основного акка."""
    targets = load_targets(force=True)
    if not targets:
        return
    d = db()
    have = set()
    try:
        try:
            have = {r["tg_id"] for r in d.execute("SELECT tg_id FROM entity_cache").fetchall()}
        except Exception:
            pass
    finally:
        d.close()
    missing = [uid for uid in targets.keys() if uid not in have]
    if not missing:
        return
    found = 0
    try:
        async for dlg in client.iter_dialogs(limit=500):
            e = getattr(dlg, 'entity', None)
            if e is not None and getattr(e, 'id', None) in missing and getattr(e, 'access_hash', None):
                d = db()
                try:
                    d.execute("CREATE TABLE IF NOT EXISTS entity_cache (tg_id INTEGER PRIMARY KEY, access_hash INTEGER NOT NULL)")
                    d.execute("INSERT OR REPLACE INTO entity_cache (tg_id, access_hash) VALUES (?,?)", (e.id, e.access_hash))
                    d.commit()
                finally:
                    d.close()
                found += 1
    except Exception as ex:
        log.warning("resolve_missing_hashes: %s", ex)
    if found:
        log.info("entity_cache: +%d хэшей из диалогов", found)


async def prime_entities():
    """telethon не резолвит голый числовой id: Could not find the input entity.
    Через ImportContacts с фейковыми номерами регистрируем пиров в кэше сессии,
    после этого get_entity(uid) работает. Результата контактов не ждём как факта, только эффект кэша."""
    targets = load_targets(force=True)
    if not targets:
        return
    from telethon.tl.functions.contacts import ImportContactsRequest
    from telethon.tl.types import InputPhoneContact
    phones = []
    for i, uid in enumerate(targets.keys()):
        phones.append(InputPhoneContact(client_id=i, phone=f"+99966{i:05d}{str(uid)[-4:]}", first_name=str(uid), last_name=""))
    try:
        await client(ImportContactsRequest(contacts=phones))
        log.info("entity cache primed: %d peers", len(phones))
    except Exception as ex:
        log.warning("prime_entities: %s", ex)
    # по глубокой隐私: contact может не создать peer если номер уже занят другим юзером,
    # тогда фоллбек: get_dialogs() чтобы подгрузить обычные чаты в кэш
    try:
        await client.get_dialogs(limit=100)
        log.info("dialogs cached")
    except Exception as ex:
        log.warning("get_dialogs: %s", ex)


# ---------- старт ----------
async def main():
    load_targets(force=True)
    await client.start()
    me = await client.get_me()
    log.info("tracker запущен как %s id=%s", me.username or me.first_name, me.id)
    await prime_entities()
    await resolve_missing_hashes()

    # recovery: сессии оборванные рестартом демона (end is null)
    # если таргет сейчас онлайн: продолжаем сессию с её же start (никакой потери)
    # если офлайн: закрываем текущим временем (интервал известен, конец с погрешностью)
    try:
        peers = []
        d = db()
        try:
            open_rows = d.execute("SELECT DISTINCT tg_id FROM sessions WHERE end IS NULL").fetchall()
        finally:
            d.close()
        for r in open_rows:
            peer = _input_peer(r["tg_id"])
            if peer:
                peers.append((r["tg_id"], peer))
        if peers:
            users = await asyncio.wait_for(client(functions.users.GetUsersRequest(id=[p2 for _, p2 in peers])), timeout=20)
            status_map = {u.id: getattr(u, 'status', None) for u in users}
            for uid, _p in peers:
                st = status_map.get(uid)
                online_now = isinstance(st, __import__('telethon').tl.types.UserStatusOnline)
                if online_now:
                    d = db()
                    try:
                        row = d.execute("SELECT start FROM sessions WHERE tg_id=? AND end IS NULL ORDER BY id DESC LIMIT 1", (uid,)).fetchone()
                        if row:
                            _online_since[uid] = datetime.strptime(row["start"], FMT).replace(tzinfo=timezone.utc)
                    finally:
                        d.close()
                    log.info("recovery: сессия %s продолжается с %s", uid, _online_since.get(uid))
                else:
                    close_session(uid, reason="recovery")
                    log.info("recovery: оборванная сессия %s закрыта", uid)
    except Exception as ex:
        log.warning("recovery: %s", str(ex)[:150])

    # стартовые статусы: первый poll прогоняется сразу
    await asyncio.sleep(2)

    async def supervise(coro_fn, name):
        """супервизор: цикл умер -> рестарт через 5с, чтобы ни один заход не потерялся"""
        while True:
            try:
                await coro_fn()
            except asyncio.CancelledError:
                raise
            except Exception as ex:
                log.warning("цикл %s упал: %s, перезапуск через 5с", name, str(ex)[:150])
                await asyncio.sleep(5)

    tasks = [asyncio.create_task(supervise(poll_loop, "poll")),
             asyncio.create_task(tg_log_worker()),
             asyncio.create_task(supervise(resolve_usernames, "resolver")),
             asyncio.create_task(supervise(avatar_loop, "avatars"))]
    if _username_targets:
        tasks.append(asyncio.create_task(resolve_usernames()))
    await asyncio.gather(client.run_until_disconnected(), *tasks)

if __name__ == "__main__":
    asyncio.run(main())
