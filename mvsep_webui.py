#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
MVSep.com Web UI (Gradio)
=========================
Веб-интерфейс для API https://mvsep.com/user-api с тем же функционалом, что и PyQt-клиент:
очередь заданий в SQLite, Algorithms Master, retry / cancel, папка на каждую песню и т.д.

Что исправлено по сравнению с PyQt-клиентом
-------------------------------------------
* "The write operation timed out": в requests таймаут чтения (15 с) действует и на отправку.
  Здесь загрузка идёт потоково, с таймаутом 300 с на сокет, с keep-alive и ретраями.
* Любой сетевой сбой (загрузка, опрос, скачивание) НЕ превращает задание в Error:
  задание автоматически ставится на повтор с нарастающей паузой.
* Зеркала API: mvsep.com -> de -> de2 -> sg (автопереключение при сбоях).
* Прокси: системный / без прокси / свой (http, https, socks5h), принудительный IPv4,
  отключение проверки SSL, ответы-заглушки DPI (HTML вместо JSON) считаются сетевой ошибкой.
* Докачка файлов (Range) и атомарная запись (.part -> финальный файл).
* Опции алгоритма сопоставляются по имени поля add_optN (а не по порядку).
* Gradio запускается с NO_PROXY для localhost и без телеметрии, чтобы VPN/прокси не ломали старт.
"""
from __future__ import annotations

import os
import sys

# --- ДО импорта gradio: локальный адрес мимо прокси, без телеметрии -----------------------------
os.environ["GRADIO_ANALYTICS_ENABLED"] = "False"
for _var in ("NO_PROXY", "no_proxy"):
    _items = [x for x in os.environ.get(_var, "").split(",") if x]
    for _h in ("127.0.0.1", "localhost", "::1"):
        if _h not in _items:
            _items.append(_h)
    os.environ[_var] = ",".join(_items)

import argparse
import dataclasses
import http.client
import json
import logging
import re
import socket
import sqlite3
import subprocess
import threading
import time
import uuid
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
from dataclasses import dataclass, field
from datetime import datetime
from logging.handlers import RotatingFileHandler

import requests
import urllib3
from requests.adapters import HTTPAdapter
from urllib3.connection import HTTPConnection

import gradio as gr

# ================================================================================================
# CONSTANTS / PATHS
# ================================================================================================
BASE_DIR = os.path.dirname(sys.executable) if getattr(sys, "frozen", False) \
    else os.path.dirname(os.path.abspath(__file__))

DB_PATH = os.path.join(BASE_DIR, "jobs_web.db")
LOG_PATH = os.path.join(BASE_DIR, "mvsep_webui.log")
CACHE_PATH = os.path.join(BASE_DIR, "algorithms_cache_web.json")
SETTINGS_PATH = os.path.join(BASE_DIR, "settings_web.json")
OLD_SETTINGS_PATH = os.path.join(BASE_DIR, "settings.json")      # настройки PyQt-клиента (только импорт)
TOKEN_PATH = os.path.join(BASE_DIR, "api_token.txt")              # тот же файл, что у PyQt-клиента
DEFAULT_OUT_DIR = os.path.join(BASE_DIR, "output")

CACHE_TTL_SECONDS = 86400
API_HOSTS = [
    "https://mvsep.com",
    "https://de.mvsep.com",
    "https://de2.mvsep.com",
    "https://sg.mvsep.com",
]
REGION_HOSTS = {
    "de": "https://de.mvsep.com",
    "de2": "https://de2.mvsep.com",
    "sg": "https://sg.mvsep.com",
}

CONNECT_TIMEOUT = 30
READ_TIMEOUT = 60
UPLOAD_SOCKET_TIMEOUT = 300       # таймаут одной операции сокета при загрузке (запись И чтение)
SCHED_INTERVAL = 2
POLL_INTERVAL = 5
MAX_JOB_ATTEMPTS = 8              # авто-повторы загрузки/скачивания на уровне задания
MAX_POLL_FAILS = 200              # подряд неудачных опросов, после чего задание -> Error
NOT_FOUND_GRACE = 90              # сек: "not_found" сразу после создания может быть лагом репликации
MAX_FIELDS = 10                   # максимум add_optN в интерфейсе

OUTPUT_FORMATS = [
    ("MP3 (320 kbps)", "0"),
    ("WAV (16 bit)", "1"),
    ("FLAC (16 bit)", "2"),
    ("M4A (lossy)", "3"),
    ("WAV (32 bit)", "4"),
    ("FLAC (24 bit)", "5"),
]
ACTIVE_STATUSES = ("Uploading", "Process", "Download")
TRANSIENT_API_MSG = re.compile(r"concurrent|too many|rate limit|try again|queue is full|busy|temporar", re.I)

# ================================================================================================
# LOGGING
# ================================================================================================
logger = logging.getLogger("mvsep")
logger.setLevel(logging.INFO)
logger.propagate = False
if not logger.handlers:
    _fmt = logging.Formatter("%(asctime)s - %(levelname)s - %(message)s")
    _fh = RotatingFileHandler(LOG_PATH, maxBytes=2_000_000, backupCount=1, encoding="utf-8")
    _fh.setFormatter(_fmt)
    _sh = logging.StreamHandler()
    _sh.setFormatter(_fmt)
    logger.addHandler(_fh)
    logger.addHandler(_sh)

urllib3.disable_warnings(urllib3.exceptions.InsecureRequestWarning)

try:
    from unidecode import unidecode as _unidecode
except ImportError:
    _unidecode = None

try:
    import soundfile as _sf
except ImportError:
    _sf = None


# ================================================================================================
# SETTINGS / TOKEN
# ================================================================================================
@dataclass
class Settings:
    output_dir: str = DEFAULT_OUT_DIR
    max_concurrent_jobs: int = 1
    show_full_path: bool = False
    output_format: str = "1"
    proxy_mode: str = "system"        # system | direct | custom
    proxy_url: str = ""
    force_ipv4: bool = False
    verify_ssl: bool = True
    api_region: str = "auto"          # auto | de | de2 | sg
    upload_retries: int = 4
    selected_algos: list = field(default_factory=list)


_settings_lock = threading.RLock()
SETTINGS = Settings()
_TOKEN = ""


def _normalize_settings(s: Settings) -> Settings:
    try:
        s.max_concurrent_jobs = max(1, int(s.max_concurrent_jobs))
    except (TypeError, ValueError):
        s.max_concurrent_jobs = 1
    try:
        s.upload_retries = min(10, max(1, int(s.upload_retries)))
    except (TypeError, ValueError):
        s.upload_retries = 4
    if s.proxy_mode not in ("system", "direct", "custom"):
        s.proxy_mode = "system"
    if s.api_region not in ("auto", "de", "de2", "sg"):
        s.api_region = "auto"
    if str(s.output_format) not in {v for _, v in OUTPUT_FORMATS}:
        s.output_format = "1"
    s.output_format = str(s.output_format)
    if not isinstance(s.selected_algos, list):
        s.selected_algos = []
    if not s.output_dir:
        s.output_dir = DEFAULT_OUT_DIR
    return s


def load_settings():
    global SETTINGS, _TOKEN
    raw = None
    for path in (SETTINGS_PATH, OLD_SETTINGS_PATH):
        if os.path.isfile(path):
            try:
                with open(path, "r", encoding="utf-8") as f:
                    raw = json.load(f)
                break
            except Exception as e:
                logger.warning(f"Cannot read {path}: {e}")
    known = {f.name for f in dataclasses.fields(Settings)}
    with _settings_lock:
        SETTINGS = _normalize_settings(Settings(**{k: v for k, v in (raw or {}).items() if k in known}))
    if os.path.isfile(TOKEN_PATH):
        try:
            with open(TOKEN_PATH, "r", encoding="utf-8") as f:
                _TOKEN = f.read().strip()
        except OSError as e:
            logger.warning(f"Cannot read token file: {e}")
    apply_ipv4(SETTINGS.force_ipv4)


def save_settings():
    with _settings_lock:
        data = dataclasses.asdict(SETTINGS)
    try:
        with open(SETTINGS_PATH, "w", encoding="utf-8") as f:
            json.dump(data, f, indent=2, ensure_ascii=False)
    except OSError as e:
        logger.warning(f"Cannot save settings: {e}")


def get_settings() -> Settings:
    with _settings_lock:
        return dataclasses.replace(SETTINGS)


def get_token() -> str:
    return _TOKEN


def set_token(token: str):
    global _TOKEN
    token = (token or "").strip()
    if token == _TOKEN:
        return
    _TOKEN = token
    try:
        with open(TOKEN_PATH, "w", encoding="utf-8") as f:
            f.write(token)
    except OSError as e:
        logger.warning(f"Cannot save token: {e}")


# ================================================================================================
# TEXT HELPERS
# ================================================================================================
_RU = dict(zip(
    "абвгдеёжзийклмнопрстуфхцчшщъыьэюя",
    ["a", "b", "v", "g", "d", "e", "yo", "zh", "z", "i", "y", "k", "l", "m", "n", "o", "p", "r", "s",
     "t", "u", "f", "kh", "ts", "ch", "sh", "shch", "", "y", "", "e", "yu", "ya"]))
_RU.update({k.upper(): v.capitalize() for k, v in list(_RU.items())})


def transliterate(text: str) -> str:
    if _unidecode:
        return _unidecode(text)
    return "".join(_RU.get(c, c) for c in text)


def safe_upload_name(path: str) -> str:
    name, ext = os.path.splitext(os.path.basename(path))
    safe = transliterate(name)
    safe = re.sub(r"[\s\-]+", "_", safe)
    safe = "".join(c for c in safe if c.isalnum() and c.isascii() or c == "_")
    safe = re.sub(r"_+", "_", safe).strip("_") or "audio"
    ext = re.sub(r"[^A-Za-z0-9.]", "", ext)
    return safe + ext


def safe_fs_name(name: str, default: str = "file") -> str:
    name = re.sub(r'[<>:"/\\|?*\x00-\x1F]', "_", name or "").strip(". ")
    return name or default


_MIME = {
    ".mp3": "audio/mpeg", ".wav": "audio/wav", ".flac": "audio/flac", ".m4a": "audio/mp4",
    ".mp4": "audio/mp4", ".ogg": "audio/ogg", ".oga": "audio/ogg", ".aac": "audio/aac",
    ".aiff": "audio/aiff", ".aif": "audio/aiff", ".wma": "audio/x-ms-wma", ".opus": "audio/opus",
    ".webm": "audio/webm", ".ac3": "audio/ac3", ".amr": "audio/amr", ".ape": "audio/ape",
    ".au": "audio/basic", ".dts": "audio/vnd.dts", ".mka": "audio/x-matroska",
    ".ra": "audio/vnd.rn-realaudio", ".voc": "audio/x-voc", ".vox": "audio/x-vox", ".caf": "audio/x-caf",
}


def get_mime(filename: str) -> str:
    return _MIME.get(os.path.splitext(filename)[1].lower(), "application/octet-stream")


def short(e, n=200) -> str:
    s = str(e).replace("\n", " ")
    return s if len(s) <= n else s[: n - 1] + "…"


def _num_key(k):
    try:
        return (0, float(k), str(k))
    except (TypeError, ValueError):
        return (1, 0.0, str(k))


def build_job_out_dir(base_out_dir: str, file_path: str, job_id: int) -> str:
    """Папка по имени песни; если занята — добавляем _job<ID> (как в PyQt-клиенте)."""
    folder = safe_fs_name(os.path.splitext(os.path.basename(file_path))[0], "audio")
    os.makedirs(base_out_dir, exist_ok=True)
    suffix = 0
    while True:
        name = folder if not suffix else f"{folder}_job{job_id}_{suffix}"
        candidate = os.path.join(base_out_dir, name)
        try:
            os.mkdir(candidate)
            return candidate
        except FileExistsError:
            suffix += 1


def output_name(raw, index, used):
    name = safe_fs_name(str(raw or ""), f"output_{index}.wav")
    stem, ext = os.path.splitext(name)
    candidate = name
    n = 1
    # Reserve both paths, including on case-insensitive Windows volumes.
    while candidate.casefold() in used or (candidate + ".part").casefold() in used:
        n += 1
        candidate = f"{stem}_{n}{ext}"
    used.update((candidate.casefold(), (candidate + ".part").casefold()))
    return candidate


# ================================================================================================
# NETWORK LAYER
# ================================================================================================
class NetworkError(Exception):
    """Временная сетевая проблема — можно повторить."""


class ApiError(Exception):
    """Сервер ответил осмысленной ошибкой — повтор бесполезен."""

    def __init__(self, msg, status=None):
        super().__init__(msg)
        self.status = status


class DiskError(Exception):
    """Проблема с локальным диском/файлом."""


class Cancelled(Exception):
    pass


_orig_gai_family = urllib3.util.connection.allowed_gai_family


def apply_ipv4(flag: bool):
    """Принудительный IPv4 (помогает с некоторыми VPN/WARP/Zapret)."""
    urllib3.util.connection.allowed_gai_family = (lambda: socket.AF_INET) if flag else _orig_gai_family


class KeepAliveAdapter(HTTPAdapter):
    """TCP keep-alive: длинная загрузка не умирает на NAT/VPN из-за простоя."""

    def init_poolmanager(self, *args, **kwargs):
        kwargs["socket_options"] = HTTPConnection.default_socket_options + [
            (socket.SOL_SOCKET, socket.SO_KEEPALIVE, 1)]
        super().init_poolmanager(*args, **kwargs)


def make_session(cfg: Settings) -> requests.Session:
    s = requests.Session()
    s.headers["User-Agent"] = "mvsep-webui/1.0"
    adapter = KeepAliveAdapter(max_retries=0, pool_connections=2, pool_maxsize=2)
    s.mount("https://", adapter)
    s.mount("http://", adapter)
    s.verify = bool(cfg.verify_ssl)
    if cfg.proxy_mode == "custom" and cfg.proxy_url.strip():
        p = cfg.proxy_url.strip()
        if "://" not in p:
            p = "http://" + p
        s.trust_env = False
        s.proxies = {"http": p, "https": p}
    elif cfg.proxy_mode == "direct":
        s.trust_env = False
        s.proxies = {}
    return s


def get_hosts(cfg: Settings) -> list:
    forced = os.environ.get("MVSEP_API_BASE")      # для тестов
    if forced:
        return [forced.rstrip("/")]
    hosts = list(API_HOSTS)
    pref = REGION_HOSTS.get(cfg.api_region)
    if pref:
        hosts.remove(pref)
        hosts.insert(0, pref)
    return hosts


_NET_EXC = (requests.RequestException, http.client.HTTPException, socket.timeout, ConnectionError, TimeoutError)


def _msg(js) -> str:
    if isinstance(js, dict):
        d = js.get("data")
        if isinstance(d, dict) and d.get("message"):
            return str(d["message"])
        if js.get("message"):
            return str(js["message"])
        if isinstance(d, str):
            return d
    return ""


def api_call(method: str, path: str, cfg: Settings, *, params=None, data=None, attempts: int = 4,
             timeout=(CONNECT_TIMEOUT, READ_TIMEOUT)):
    """Запрос с ретраями и переключением зеркал. Возвращает (status_code, json). Бросает NetworkError."""
    hosts = get_hosts(cfg)
    attempts = max(attempts, len(hosts))
    last = None
    for i in range(attempts):
        host = hosts[i % len(hosts)]
        session = make_session(cfg)
        try:
            r = session.request(method, host + path, params=params, data=data, timeout=timeout)
        except _NET_EXC as e:
            last = e
            logger.warning(f"{method} {host}{path}: {short(e)}")
        else:
            if r.status_code == 429 or r.status_code >= 500:
                last = NetworkError(f"HTTP {r.status_code}")
                logger.warning(f"{method} {host}{path}: HTTP {r.status_code}")
            else:
                try:
                    return r.status_code, r.json()
                except ValueError:
                    last = NetworkError(f"non-JSON answer (HTTP {r.status_code}) — возможно блокировка/DPI/captive portal")
                    logger.warning(f"{method} {host}{path}: {last}")
        finally:
            session.close()
        time.sleep(min(0.5 * 2 ** (i // len(hosts)), 8))
    raise NetworkError(short(last, 300))


class MultipartStream:
    """Потоковый multipart/form-data: файл не читается целиком в память, есть прогресс и отмена."""

    def __init__(self, fields: dict, file_field: str, path: str, filename: str, mime: str,
                 progress_cb=None, cancel_check=None):
        self.boundary = uuid.uuid4().hex
        b = self.boundary
        pre = bytearray()
        for k, v in fields.items():
            pre += (f'--{b}\r\nContent-Disposition: form-data; name="{k}"\r\n\r\n{v}\r\n').encode("utf-8")
        pre += (f'--{b}\r\nContent-Disposition: form-data; name="{file_field}"; filename="{filename}"\r\n'
                f"Content-Type: {mime}\r\n\r\n").encode("utf-8")
        self._pre = bytes(pre)
        self._post = f"\r\n--{b}--\r\n".encode("utf-8")
        try:
            self._size = os.path.getsize(path)
            self._fh = open(path, "rb")
        except OSError as e:
            raise DiskError(f"Cannot open {path}: {e}")
        self._total = len(self._pre) + self._size + len(self._post)
        self._pos = 0
        self._progress_cb = progress_cb
        self._cancel_check = cancel_check

    def __len__(self):
        return self._total

    def __iter__(self):
        while True:
            chunk = self.read(65536)
            if not chunk:
                return
            yield chunk

    def tell(self):
        return self._pos

    def seek(self, pos, whence=0):
        if pos != 0 or whence != 0:
            raise OSError("only seek(0) supported")
        self._fh.seek(0)
        self._pos = 0
        return 0

    def read(self, n=-1):
        if self._cancel_check and self._cancel_check():
            raise Cancelled()
        if n is None or n < 0:
            n = self._total - self._pos
        pl = len(self._pre)
        out, remaining = [], n
        while remaining > 0 and self._pos < self._total:
            if self._pos < pl:
                chunk = self._pre[self._pos:self._pos + remaining]
            elif self._pos < pl + self._size:
                chunk = self._fh.read(min(remaining, pl + self._size - self._pos))
                if not chunk:
                    raise DiskError("Input file changed/shrank during upload")
            else:
                off = self._pos - pl - self._size
                chunk = self._post[off:off + remaining]
            out.append(chunk)
            self._pos += len(chunk)
            remaining -= len(chunk)
        if self._progress_cb:
            self._progress_cb(self._pos, self._total)
        return b"".join(out)

    def close(self):
        try:
            self._fh.close()
        except Exception:
            pass


def create_separation(path: str, token: str, sep_type: str, opts: dict, output_format: str,
                      cfg: Settings, progress_cb=None, cancel_check=None) -> str:
    """Загрузка файла и создание задания. Возвращает hash. Ретраи + смена зеркал внутри."""
    if not os.path.isfile(path):
        raise ApiError(f"File not found: {path}", 404)
    filename = safe_upload_name(path)
    mime = get_mime(path)
    fields = {"api_token": token, "sep_type": str(sep_type), "output_format": str(output_format), "is_demo": "0"}
    fields.update({k: str(v) for k, v in opts.items()})

    hosts = get_hosts(cfg)
    attempts = max(1, cfg.upload_retries)
    last = None
    for i in range(attempts):
        if cancel_check and cancel_check():
            raise Cancelled()
        host = hosts[i % len(hosts)]
        stream = MultipartStream(fields, "audiofile", path, filename, mime, progress_cb, cancel_check)
        session = make_session(cfg)
        logger.info(f"Upload '{os.path.basename(path)}' -> {host} (attempt {i + 1}/{attempts})")
        try:
            r = session.post(
                host + "/api/separation/create", data=stream,
                headers={"Content-Type": f"multipart/form-data; boundary={stream.boundary}"},
                timeout=(CONNECT_TIMEOUT, UPLOAD_SOCKET_TIMEOUT))
        except (Cancelled, DiskError):
            raise
        except _NET_EXC as e:
            last = e
            logger.warning(f"Upload attempt {i + 1} via {host} failed: {short(e)}")
            time.sleep(min(2 ** (i + 1), 30))
            continue
        finally:
            stream.close()
            session.close()

        if r.status_code == 429 or r.status_code >= 500:
            last = NetworkError(f"HTTP {r.status_code}")
            logger.warning(f"Upload attempt {i + 1} via {host}: HTTP {r.status_code}")
            time.sleep(min(2 ** (i + 1), 30))
            continue
        try:
            js = r.json()
        except ValueError:
            last = NetworkError(f"non-JSON answer (HTTP {r.status_code}) — возможно блокировка/DPI")
            logger.warning(f"Upload attempt {i + 1} via {host}: {last}")
            time.sleep(min(2 ** (i + 1), 30))
            continue
        data = js.get("data") if isinstance(js, dict) else None
        if isinstance(js, dict) and js.get("success") and isinstance(data, dict) and data.get("hash"):
            logger.info(f"Separation created. Hash: {data['hash']}")
            return str(data["hash"])
        raise ApiError(_msg(js) or f"HTTP {r.status_code}", r.status_code)
    raise NetworkError(f"upload failed after {attempts} attempts: {short(last, 300)}")


def check_result(hash_val: str, cfg: Settings) -> dict:
    _, js = api_call("GET", "/api/separation/get", cfg, params={"hash": hash_val}, attempts=3)
    if not isinstance(js, dict):
        raise NetworkError("unexpected answer format")
    return js


def cancel_separation(hash_val: str, token: str, cfg: Settings):
    try:
        _, js = api_call("POST", "/api/separation/cancel", cfg,
                         data={"api_token": token, "hash": hash_val}, attempts=2)
        return bool(js.get("success")), js
    except NetworkError as e:
        return False, {"error": str(e)}


def download_file(url: str, filename: str, dest_dir: str, cfg: Settings, cancel_check=None,
                  attempts: int = 6) -> str:
    """Скачивание с докачкой (Range) и атомарной записью. NetworkError / ApiError / DiskError."""
    try:
        os.makedirs(dest_dir, exist_ok=True)
    except OSError as e:
        raise DiskError(f"Cannot create {dest_dir}: {e}")
    final = os.path.join(dest_dir, filename)
    part = final + ".part"
    last = None
    for i in range(attempts):
        if cancel_check and cancel_check():
            raise Cancelled()
        session = make_session(cfg)
        try:
            pos = os.path.getsize(part) if os.path.exists(part) else 0
            headers = {"Range": f"bytes={pos}-"} if pos else {}
            with session.get(url, headers=headers, stream=True, timeout=(CONNECT_TIMEOUT, READ_TIMEOUT)) as r:
                if r.status_code == 416:
                    os.remove(part)
                    last = NetworkError("416, restarting from zero")
                    continue
                if r.status_code == 429 or r.status_code >= 500:
                    raise NetworkError(f"HTTP {r.status_code}")
                if r.status_code >= 400:
                    raise ApiError(f"Download HTTP {r.status_code}", r.status_code)
                resume = pos > 0 and r.status_code == 206
                clen = r.headers.get("content-length")
                total = (int(clen) + (pos if resume else 0)) if clen and clen.isdigit() else None
                try:
                    with open(part, "ab" if resume else "wb") as f:
                        for chunk in r.iter_content(chunk_size=65536):
                            if cancel_check and cancel_check():
                                raise Cancelled()
                            if chunk:
                                f.write(chunk)
                except OSError as e:
                    if isinstance(e, requests.RequestException):
                        raise
                    raise DiskError(f"Write error: {e}")
            size = os.path.getsize(part)
            if total is not None and size != total:
                raise NetworkError(f"incomplete download: {size} of {total} bytes")
            os.replace(part, final)
            logger.info(f"Downloaded {filename} ({size} bytes)")
            return final
        except (Cancelled, ApiError, DiskError):
            raise
        except (NetworkError,) + _NET_EXC as e:
            last = e
            logger.warning(f"Download '{filename}' attempt {i + 1}/{attempts}: {short(e)}")
            time.sleep(min(2 ** (i + 1), 30))
        finally:
            session.close()
    raise NetworkError(f"download failed: {short(last, 300)}")


# ================================================================================================
# ALGORITHMS
# ================================================================================================
ALGOS: dict = {}
_algos_lock = threading.Lock()


def _parse_algorithms(raw) -> dict:
    if isinstance(raw, dict):
        raw = raw.get("data") or []
    result = {}
    for a in raw if isinstance(raw, list) else []:
        if not isinstance(a, dict) or a.get("render_id") is None:
            continue
        fields = []
        for idx, f in enumerate(a.get("algorithm_fields") or [], 1):
            if not isinstance(f, dict):
                continue
            opts = f.get("options") or {}
            if isinstance(opts, str):
                try:
                    opts = json.loads(opts or "{}")
                except ValueError:
                    opts = {}
            if not isinstance(opts, dict):
                opts = {}
            m = re.match(r"add_opt(\d+)$", str(f.get("name", "")))
            n = int(m.group(1)) if m else idx
            if not 1 <= n <= MAX_FIELDS:
                continue
            olist = sorted(((str(k), str(v)) for k, v in opts.items()), key=lambda kv: _num_key(kv[0]))
            dk = f.get("default_key")
            fields.append({
                "n": n, "name": f"add_opt{n}", "text": str(f.get("text") or f"Option {n}"),
                "options_list": olist, "options_map": dict(olist),
                "default": "" if dk is None else str(dk),
            })
        result[str(a["render_id"])] = {"id": str(a["render_id"]), "name": str(a.get("name") or a["render_id"]),
                                       "fields": fields}
    return result


def load_algorithms(force: bool = False) -> tuple:
    """Кэш (24 ч) -> сервер -> устаревший кэш. Возвращает (ok, message)."""
    global ALGOS
    cache = None
    if os.path.isfile(CACHE_PATH):
        try:
            with open(CACHE_PATH, "r", encoding="utf-8") as f:
                cache = json.load(f)
        except Exception as e:
            logger.warning(f"Bad algorithms cache: {e}")
    if cache and not force and time.time() - cache.get("timestamp", 0) < CACHE_TTL_SECONDS:
        parsed = _parse_algorithms(cache.get("raw"))
        if parsed:
            with _algos_lock:
                ALGOS = parsed
            return True, f"{len(parsed)} algorithms (cache)"
    try:
        _, js = api_call("GET", "/api/app/algorithms", get_settings(), attempts=6, timeout=(15, 45))
        parsed = _parse_algorithms(js)
        if not parsed:
            raise NetworkError("empty algorithms list")
        with _algos_lock:
            ALGOS = parsed
        try:
            with open(CACHE_PATH, "w", encoding="utf-8") as f:
                json.dump({"timestamp": int(time.time()), "raw": js}, f, ensure_ascii=False)
        except OSError as e:
            logger.warning(f"Cannot write algorithms cache: {e}")
        logger.info(f"Loaded {len(parsed)} algorithms from server")
        return True, f"{len(parsed)} algorithms (server)"
    except NetworkError as e:
        if cache:
            parsed = _parse_algorithms(cache.get("raw"))
            if parsed:
                with _algos_lock:
                    ALGOS = parsed
                return True, f"{len(parsed)} algorithms (old cache; server unreachable: {short(e, 80)})"
        return False, f"Cannot load algorithms: {short(e, 150)}"


def algo_label(sep_key, opts: dict) -> str:
    a = ALGOS.get(str(sep_key))
    if not a:
        return f"#{sep_key}" + (f" {opts}" if opts else "")
    texts = []
    for f in a["fields"]:
        v = opts.get(f["name"])
        if v is None or v == "":
            continue
        texts.append(f["options_map"].get(str(v), str(v)))
    return a["name"] + (": " + ", ".join(texts) if texts else "")


# ================================================================================================
# DATABASE
# ================================================================================================
@contextmanager
def db():
    conn = sqlite3.connect(DB_PATH, timeout=15)
    conn.row_factory = sqlite3.Row
    try:
        conn.execute("PRAGMA journal_mode=WAL")
        yield conn
        conn.commit()
    except sqlite3.Error:
        conn.rollback()
        raise
    finally:
        conn.close()


def init_db():
    with db() as c:
        c.execute("""CREATE TABLE IF NOT EXISTS Jobs (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            start_time INTEGER NOT NULL, update_time INTEGER NOT NULL,
            filename TEXT NOT NULL, out_dir TEXT NOT NULL, result_dir TEXT DEFAULT '',
            hash TEXT DEFAULT '', hash_time INTEGER DEFAULT 0,
            status TEXT NOT NULL, separation TEXT NOT NULL, options TEXT NOT NULL DEFAULT '{}',
            output_format TEXT NOT NULL DEFAULT '1',
            attempts INTEGER DEFAULT 0, next_try INTEGER DEFAULT 0, poll_fail INTEGER DEFAULT 0,
            dl_failed INTEGER DEFAULT 0, message TEXT DEFAULT '')""")
        c.execute("""CREATE TABLE IF NOT EXISTS Log (
            id INTEGER PRIMARY KEY AUTOINCREMENT, job_id INTEGER, update_time INTEGER,
            action TEXT NOT NULL, comment TEXT NOT NULL)""")
        c.execute("UPDATE Jobs SET status='Added', message='Restarted, re-queued' WHERE status='Uploading'")


def log_event(job_id, action, comment=""):
    try:
        with db() as c:
            c.execute("INSERT INTO Log (job_id, update_time, action, comment) VALUES (?,?,?,?)",
                      (job_id, int(time.time()), action, comment))
    except sqlite3.Error as e:
        logger.error(f"log_event: {e}")


def update_job(job_id, where_status=None, **kw) -> int:
    kw.setdefault("update_time", int(time.time()))
    sql = "UPDATE Jobs SET " + ", ".join(f"{k}=?" for k in kw) + " WHERE id=?"
    vals = list(kw.values()) + [job_id]
    if where_status:
        if isinstance(where_status, str):
            where_status = (where_status,)
        sql += " AND status IN (" + ",".join("?" * len(where_status)) + ")"
        vals += list(where_status)
    try:
        with db() as c:
            return c.execute(sql, vals).rowcount
    except sqlite3.Error as e:
        logger.error(f"update_job {job_id}: {e}")
        return 0


def get_job(job_id):
    try:
        with db() as c:
            return c.execute("SELECT * FROM Jobs WHERE id=?", (job_id,)).fetchone()
    except sqlite3.Error as e:
        logger.error(f"get_job: {e}")
        return None


def add_job(file_path, out_dir, sep_type, opts, output_format) -> int:
    now = int(time.time())
    with db() as c:
        cur = c.execute(
            "INSERT INTO Jobs (start_time, update_time, filename, out_dir, status, separation, options, "
            "output_format, message) VALUES (?,?,?,?,?,?,?,?,?)",
            (now, now, file_path, out_dir, "Added", str(sep_type), json.dumps(opts, sort_keys=True),
             output_format, "Queued locally"))
        job_id = cur.lastrowid
        c.execute("INSERT INTO Log (job_id, update_time, action, comment) VALUES (?,?,?,?)",
                  (job_id, now, "Added", ""))
    return job_id


def is_duplicate(file_path, sep_type, opts, out_dir, output_format) -> bool:
    with db() as c:
        return c.execute(
            "SELECT 1 FROM Jobs WHERE filename=? AND separation=? AND options=? "
            "AND out_dir=? AND output_format=? "
            "AND status IN ('Added','Uploading','Process','Download')",
            (file_path, str(sep_type), json.dumps(opts, sort_keys=True),
             out_dir, str(output_format))).fetchone() is not None


# ================================================================================================
# WORKER
# ================================================================================================
class Worker:
    def __init__(self):
        self.stop_evt = threading.Event()
        self.pool = ThreadPoolExecutor(max_workers=8, thread_name_prefix="job")
        self.lock = threading.Lock()
        self.inflight = set()
        self.cancel_ids = set()
        self.last_poll = {}
        self.done_files = {}
        self._warned_token = 0.0
        self.thread = threading.Thread(target=self._loop, name="scheduler", daemon=True)

    def start(self):
        self.thread.start()
        logger.info("Worker started")

    def stop(self):
        self.stop_evt.set()

    def _loop(self):
        while not self.stop_evt.is_set():
            try:
                self._tick()
            except Exception:
                logger.exception("Scheduler error")
            self.stop_evt.wait(SCHED_INTERVAL)

    def _submit(self, fn, jid):
        with self.lock:
            self.inflight.add(jid)

        def run():
            try:
                fn(jid)
            except Exception:
                logger.exception(f"Job {jid}: unexpected error")
                self._fail(jid, "Internal error, see log")
            finally:
                with self.lock:
                    current = get_job(jid)
                    if not current or current["status"] not in ACTIVE_STATUSES:
                        self.forget(jid)
                    self.inflight.discard(jid)
                    self.cancel_ids.discard(jid)

        self.pool.submit(run)

    def forget(self, jid):
        self.last_poll.pop(jid, None)
        self.done_files.pop(jid, None)

    def _tick(self):
        if not get_token():
            if time.time() - self._warned_token > 60:
                self._warned_token = time.time()
                with db() as c:
                    n = c.execute("SELECT COUNT(*) FROM Jobs WHERE status='Added'").fetchone()[0]
                if n:
                    logger.warning("API token is empty — queued jobs are waiting")
            return
        cfg = get_settings()
        with db() as c:
            rows = c.execute("SELECT id, status, next_try FROM Jobs WHERE status IN "
                             "('Added','Uploading','Process','Download') ORDER BY id").fetchall()
        active = sum(1 for r in rows if r["status"] in ACTIVE_STATUSES)
        now = time.time()
        for r in rows:
            jid, st = r["id"], r["status"]
            with self.lock:
                if jid in self.inflight:
                    continue
            if st == "Added":
                if r["next_try"] > now or active >= cfg.max_concurrent_jobs:
                    continue
                if update_job(jid, where_status="Added", status="Uploading", message="Starting upload"):
                    active += 1
                    self._submit(self._run_upload, jid)
            elif st in ("Process", "Download"):
                if now - self.last_poll.get(jid, 0) < POLL_INTERVAL:
                    continue
                self.last_poll[jid] = now
                self._submit(self._run_poll, jid)
            elif st == "Uploading":      # осиротевшее
                update_job(jid, where_status="Uploading", status="Added")

    # ---------------------------------------------------------------------------------- upload
    def _run_upload(self, jid):
        row = get_job(jid)
        if not row or row["status"] != "Uploading":
            return
        token, cfg = get_token(), get_settings()
        try:
            opts = json.loads(row["options"] or "{}")
        except ValueError:
            opts = {}
        last_report = [0.0]

        def progress(sent, total):
            t = time.time()
            if t - last_report[0] >= 2:
                last_report[0] = t
                update_job(jid, where_status=row["status"], message=f"Uploading {sent * 100 // max(total, 1)}%")

        def cancelled():
            return jid in self.cancel_ids

        try:
            hash_val = create_separation(row["filename"], token, row["separation"], opts,
                                         row["output_format"], cfg, progress, cancelled)
        except Cancelled:
            logger.info(f"Job {jid}: upload cancelled")
            return
        except DiskError as e:
            self._fail(jid, f"File problem: {e}", "Upload Error")
            return
        except ApiError as e:
            if TRANSIENT_API_MSG.search(str(e)):
                self._requeue(jid, row, str(e))
            else:
                self._fail(jid, str(e), "Start Error")
            return
        except NetworkError as e:
            self._requeue(jid, row, str(e))
            return

        n = update_job(jid, where_status="Uploading", hash=hash_val, hash_time=int(time.time()),
                       status="Process", message="Queued on server", attempts=0, poll_fail=0)
        if n:
            log_event(jid, "Added -> Process", hash_val)
            logger.info(f"Job {jid} -> Process ({hash_val})")
        else:                              # отменили во время загрузки
            cancel_separation(hash_val, token, cfg)
            logger.info(f"Job {jid} was cancelled during upload; server job cancelled")

    def _requeue(self, jid, row, reason):
        attempts = (row["attempts"] or 0) + 1
        if attempts >= MAX_JOB_ATTEMPTS:
            self._fail(jid, f"Gave up after {attempts} attempts: {short(reason, 150)}", "Start Error")
            return
        delay = min(300, 10 * 2 ** (attempts - 1))
        update_job(jid, where_status="Uploading", status="Added", attempts=attempts,
                   next_try=int(time.time()) + delay,
                   message=f"Network problem, retry {attempts}/{MAX_JOB_ATTEMPTS} in {delay}s: {short(reason, 120)}")
        logger.warning(f"Job {jid}: re-queued ({attempts}/{MAX_JOB_ATTEMPTS}), next try in {delay}s")

    def _fail(self, jid, reason, action="Error", **extra):
        if not update_job(jid, where_status=ACTIVE_STATUSES, status="Error",
                          message=short(reason, 300), **extra):
            return
        log_event(jid, action, reason)
        logger.error(f"Job {jid}: {reason}")

    # ------------------------------------------------------------------------------------ poll
    def _run_poll(self, jid):
        row = get_job(jid)
        if not row or row["status"] not in ("Process", "Download"):
            return
        h = row["hash"]
        if not h:
            self._fail(jid, "No hash for processing job")
            return
        cfg = get_settings()
        try:
            js = check_result(h, cfg)
        except NetworkError as e:
            fails = (row["poll_fail"] or 0) + 1
            if fails >= MAX_POLL_FAILS:
                self._fail(jid, f"Server unreachable for too long: {short(e, 150)}")
            else:
                update_job(jid, where_status=row["status"], poll_fail=fails, message=f"Network problem while polling ({fails}): {short(e, 100)}")
            return


        status = str(js.get("status") or "")
        success = bool(js.get("success"))
        data = js.get("data") if isinstance(js.get("data"), dict) else {}
        age = time.time() - (row["hash_time"] or row["start_time"])

        if status in ("waiting", "processing", "distributing", "merging"):
            if row["poll_fail"]:
                update_job(jid, where_status=row["status"], poll_fail=0)
            text = data.get("message") or status
            if status == "waiting" and data.get("current_order") is not None:
                text = f"waiting in queue: {data.get('current_order')} of {data.get('queue_count')}"
            elif status == "distributing" and data.get("all_chunks"):
                text = f"distributing: {data.get('finished_chunks', 0)}/{data.get('all_chunks')} parts"
            if row["status"] == "Process":
                update_job(jid, where_status=row["status"], message=short(text, 150))
                return
        if status == "failed":
            self._fail(jid, f"Separation failed: {_msg(js) or 'unknown server-side failure'}", "Process -> Error")
            return
        if status == "done":
            self._handle_done(jid, row, data, cfg)
            return

        if status == "not_found" or not success:
            if age < NOT_FOUND_GRACE:
                update_job(jid, where_status=row["status"], message="Waiting for the server to register the job")
                return
            self._fail(jid, _msg(js) or "Hash not found or expired", "Process -> Error")
            return
        fails = (row["poll_fail"] or 0) + 1
        if fails >= MAX_POLL_FAILS:
            self._fail(jid, f"Unrecognized server status: {status}")
        else:
            update_job(jid, where_status=row["status"], poll_fail=fails,
                       message=f"Unrecognized status: {status} ({fails}/{MAX_POLL_FAILS})")

    # -------------------------------------------------------------------------------- download
    def _handle_done(self, jid, row, data, cfg):
        files = data.get("files")
        if not isinstance(files, list) or not files:
            self._fail(jid, "Finished, but there are no output files", "Process -> Error")
            return
        if not update_job(jid, where_status=("Process", "Download"), status="Download", poll_fail=0,
                          message=f"Downloading {len(files)} file(s)"):
            return
        out_dir = row["result_dir"]
        if not out_dir:
            try:
                out_dir = build_job_out_dir(row["out_dir"], row["filename"], jid)
            except OSError as exc:
                self._fail(jid, f"Cannot create result directory: {exc}", dl_failed=1)
                return
            if not update_job(jid, where_status="Download", result_dir=out_dir):
                return
        done = self.done_files.setdefault(jid, set())
        cancelled = lambda: jid in self.cancel_ids
        errors, saved = [], 0
        used = set()
        for i, fi in enumerate(files, 1):
            if not isinstance(fi, dict):
                errors.append(f"Invalid file entry {i}")
                continue
            name = output_name(fi.get("download"), i, used)
            url = str(fi.get("url") or "").replace("\\/", "/").strip()
            if not url:
                errors.append(f"Missing URL for {name}")
                continue
            if name in done and os.path.exists(os.path.join(out_dir, name)):
                saved += 1
                continue
            update_job(jid, where_status="Download", message=f"Downloading {i}/{len(files)}: {name}")
            try:
                download_file(url, name, out_dir, cfg, cancelled)
                done.add(name)
                saved += 1
            except Cancelled:
                logger.info(f"Job {jid}: download cancelled")
                return
            except (ApiError, DiskError) as e:
                self._fail(jid, f"Download failed ({name}): {e}", "Download Error", dl_failed=1)
                return
            except NetworkError as e:
                errors.append(f"{name}: {short(e, 100)}")
        if not errors and saved == len(files):
            if update_job(jid, where_status="Download", status="Complete", dl_failed=0,
                          message=f"{saved} file(s) -> {out_dir}"):
                log_event(jid, "Download -> Complete", out_dir)
                logger.info(f"Job {jid} complete: {saved} file(s) in {out_dir}")
            self.done_files.pop(jid, None)
            return

        attempts = (row["attempts"] or 0) + 1
        if attempts >= MAX_JOB_ATTEMPTS:
            self._fail(jid, f"Download failed after {attempts} rounds: {'; '.join(errors)}",
                       "Download Error", dl_failed=1)
        else:
            update_job(jid, where_status="Download", attempts=attempts,
                       message=f"Download problem, retry {attempts}/{MAX_JOB_ATTEMPTS}: {'; '.join(errors)[:150]}")


WORKER = Worker()


# ================================================================================================
# UI HELPERS
# ================================================================================================
def to_job_id(v):
    try:
        return int(v)
    except (TypeError, ValueError):
        return None


def jobs_table():
    show_full = get_settings().show_full_path
    rows = []
    try:
        with db() as c:
            for r in c.execute("SELECT * FROM Jobs ORDER BY id DESC").fetchall():
                try:
                    opts = json.loads(r["options"] or "{}")
                except ValueError:
                    opts = {}
                rows.append([
                    r["id"],
                    r["filename"] if show_full else os.path.basename(r["filename"]),
                    algo_label(r["separation"], opts),
                    r["status"],
                    short(r["message"] or "", 160),
                    datetime.fromtimestamp(r["update_time"]).strftime("%Y-%m-%d %H:%M:%S"),
                ])
    except sqlite3.Error as e:
        logger.error(f"jobs_table: {e}")
    return rows


def read_log_tail(max_bytes=60000) -> str:
    try:
        with open(LOG_PATH, "rb") as f:
            f.seek(0, 2)
            size = f.tell()
            f.seek(max(0, size - max_bytes))
            text = f.read().decode("utf-8", "ignore")
        if size > max_bytes and "\n" in text:
            text = text.split("\n", 1)[1]
        return text
    except OSError:
        return ""


def open_path(path: str):
    if sys.platform == "win32":
        os.startfile(path)                       # noqa
    elif sys.platform == "darwin":
        subprocess.Popen(["open", path])
    else:
        subprocess.Popen(["xdg-open", path])


def selected_text() -> str:
    sel = get_settings().selected_algos
    if not sel:
        return "(no algorithms selected)"
    return "\n".join(f"{i}. {algo_label(e['id'], e['opts'])}" for i, e in enumerate(sel, 1))


def algo_choices():
    with _algos_lock:
        return sorted(((a["name"], k) for k, a in ALGOS.items()), key=lambda x: x[0].lower())


def slot_updates(algo_id):
    a = ALGOS.get(str(algo_id)) if algo_id is not None else None
    by_n = {f["n"]: f for f in a["fields"]} if a else {}
    ups = []
    for n in range(1, MAX_FIELDS + 1):
        f = by_n.get(n)
        if not f:
            ups.append(gr.update(visible=False, value=None, choices=[]))
            continue
        choices = [(t, k) for k, t in f["options_list"]]
        if choices:
            value = f["default"] if f["default"] in f["options_map"] else choices[0][1]
        else:
            value = f["default"]
        ups.append(gr.update(visible=True, label=f"Option {n}: {f['text']}", choices=choices, value=value))
    return ups


def collect_paths(files, paths_text) -> list:
    out = []
    for f in files or []:
        p = f if isinstance(f, str) else getattr(f, "name", None)
        if p:
            out.append(os.path.normpath(p))
    for line in (paths_text or "").splitlines():
        p = line.strip().strip('"').strip("'")
        if p:
            out.append(os.path.normpath(os.path.expanduser(p)))
    seen, uniq = set(), []
    for p in out:
        if p not in seen:
            seen.add(p)
            uniq.append(p)
    return uniq


def sample_rate_warnings(paths) -> list:
    if not _sf:
        return []
    res = []
    for p in paths:
        try:
            sr = int(_sf.info(p).samplerate)
            if sr != 44100:
                res.append(f"{os.path.basename(p)} — {sr} Hz")
        except Exception:
            pass
    return res


# ================================================================================================
# UI HANDLERS
# ================================================================================================
def on_algo_change(algo_id):
    return slot_updates(algo_id)


def on_add_algo(algo_id, *vals):
    a = ALGOS.get(str(algo_id)) if algo_id is not None else None
    if not a:
        raise gr.Error("Select an algorithm first.")
    opts = {}
    for f in a["fields"]:
        v = vals[f["n"] - 1] if f["n"] - 1 < len(vals) else None
        v = "" if v is None else str(v)
        if f["options_map"] and v not in f["options_map"]:
            raise gr.Error(f"Invalid value for Option {f['n']} ({f['text']}).")
        opts[f["name"]] = v
    entry = {"id": a["id"], "opts": opts}
    with _settings_lock:
        if entry not in SETTINGS.selected_algos:
            SETTINGS.selected_algos.append(entry)
    save_settings()
    return selected_text()


def on_remove_last():
    with _settings_lock:
        if SETTINGS.selected_algos:
            SETTINGS.selected_algos.pop()
    save_settings()
    return selected_text()


def on_clear_algos():
    with _settings_lock:
        SETTINGS.selected_algos = []
    save_settings()
    return selected_text()


def on_reload_algos():
    ok, msg = load_algorithms(force=True)
    return gr.update(choices=algo_choices()), ("✅ " if ok else "❌ ") + msg


def on_check_token(token):
    token = (token or "").strip()
    if not token:
        return "❌ Enter API token first."
    set_token(token)
    try:
        status, js = api_call("GET", "/api/app/user", get_settings(), params={"api_token": token}, attempts=4)
    except NetworkError as e:
        return f"❌ Network error: {short(e)}"
    if not (isinstance(js, dict) and js.get("success")):
        return f"❌ Invalid token ({_msg(js) or 'HTTP ' + str(status)})"
    d = js.get("data") or {}
    return (f"✅ **{d.get('name', '?')}** ({d.get('email', '?')}) — credits: {d.get('premium_minutes', '?')}, "
            f"premium usage: {'on' if str(d.get('premium_enabled')) == '1' else 'off'}, "
            f"current queue: {d.get('current_queue', '—')}")


def on_create(files, paths_text, token, out_dir, max_jobs, out_fmt):
    token = (token or "").strip()
    paths = collect_paths(files, paths_text)
    sel = list(get_settings().selected_algos)
    problems = []
    if not token:
        problems.append("API token is empty")
    if not paths:
        problems.append("no audio files selected")
    if not sel:
        problems.append("no algorithms selected (Algorithms Master)")
    if problems:
        return "❌ " + "; ".join(problems), jobs_table()

    set_token(token)
    out_dir = os.path.normpath(os.path.expanduser((out_dir or "").strip() or DEFAULT_OUT_DIR))
    try:
        os.makedirs(out_dir, exist_ok=True)
    except OSError as e:
        return f"❌ Cannot create output dir: {e}", jobs_table()
    with _settings_lock:
        SETTINGS.output_dir = out_dir
        SETTINGS.output_format = str(out_fmt)
        try:
            SETTINGS.max_concurrent_jobs = max(1, int(max_jobs))
        except (TypeError, ValueError):
            pass
        _normalize_settings(SETTINGS)
    save_settings()

    added = skipped = 0
    missing = []
    for e in sel:
        for p in paths:
            if not os.path.isfile(p):
                if p not in missing:
                    missing.append(p)
                continue
            if is_duplicate(p, e["id"], e["opts"], out_dir, out_fmt):
                skipped += 1
                continue
            add_job(p, out_dir, e["id"], e["opts"], str(out_fmt))
            added += 1
    msg = f"✅ Added: {added} job(s)."
    if skipped:
        msg += f" Skipped (duplicates): {skipped}."
    if missing:
        msg += f" ⚠️ Not found: {', '.join(os.path.basename(m) for m in missing)}."
    sr = sample_rate_warnings([p for p in paths if os.path.isfile(p)])
    if sr:
        msg += " ℹ️ Sample rate ≠ 44100 Hz (server will resample): " + "; ".join(sr)
    return msg, jobs_table()


def on_table_select(evt: gr.SelectData):
    try:
        row = evt.row_value
        return int(row[0])
    except Exception:
        pass
    try:
        rows = jobs_table()
        return int(rows[evt.index[0]][0])
    except Exception:
        return gr.update()


def _need_job(job_id):
    jid = to_job_id(job_id)
    if jid is None:
        raise gr.Error("Select a job in the table first.")
    row = get_job(jid)
    if not row:
        raise gr.Error(f"Job {jid} not found.")
    return jid, row


def on_open_folder(job_id):
    jid, row = _need_job(job_id)
    folder = row["result_dir"] or build_job_out_dir(row["out_dir"], row["filename"], jid)
    if not os.path.isdir(folder):
        folder = row["out_dir"]
    if not os.path.isdir(folder):
        raise gr.Error(f"Folder does not exist yet: {folder}")
    try:
        open_path(folder)
    except Exception as e:
        raise gr.Error(f"Cannot open folder: {e}")
    gr.Info(f"Opened: {folder}")


def on_retry(job_id):
    with WORKER.lock:
        jid, row = _need_job(job_id)
        if jid in WORKER.inflight:
            raise gr.Error("Wait for the previous attempt to stop.")
        if row["status"] not in ("Error", "Cancelled"):
            raise gr.Error("Only failed or cancelled jobs can be retried.")
        WORKER.forget(jid)
        WORKER.cancel_ids.discard(jid)
        if row["hash"] and row["dl_failed"]:
            changes = dict(status="Download", message="Retrying download")
        else:
            changes = dict(status="Added", hash="", hash_time=0, result_dir="",
                           dl_failed=0, message="Manual retry")
        if not update_job(jid, where_status=row["status"], attempts=0,
                          next_try=0, poll_fail=0, **changes):
            raise gr.Error("Job changed. Refresh and retry.")
    log_event(jid, "Manual retry")
    return jobs_table()


def on_cancel(job_id):
    with WORKER.lock:
        jid, row = _need_job(job_id)
        st = row["status"]
        if st not in ("Added", *ACTIVE_STATUSES):
            raise gr.Error("Only queued or active jobs can be cancelled.")
        if not update_job(jid, where_status=st, status="Cancelled", message="Cancelled by user"):
            raise gr.Error("Job changed. Refresh and retry.")
        if jid in WORKER.inflight:
            WORKER.cancel_ids.add(jid)
        else:
            WORKER.forget(jid)
    if st in ("Process", "Download") and row["hash"]:
        ok, resp = cancel_separation(row["hash"], get_token(), get_settings())
        if not ok:
            logger.warning(f"Job {jid}: server-side cancel failed ({resp})")
    log_event(jid, "Cancelled by user")
    logger.info(f"Job {jid} cancelled")
    return jobs_table()


def on_clean_table(confirm):
    if not confirm:
        raise gr.Error("Tick 'Confirm' next to the button first.")
    with WORKER.lock, db() as c:
        c.execute("BEGIN IMMEDIATE")
        rows = c.execute("SELECT id FROM Jobs WHERE status IN ('Complete','Cancelled','Error')")
        ids = [(r["id"],) for r in rows if r["id"] not in WORKER.inflight]
        c.executemany("DELETE FROM Log WHERE job_id=?", ids)
        c.executemany("DELETE FROM Jobs WHERE id=?", ids)
        for (jid,) in ids:
            WORKER.forget(jid)
    logger.info("Removed %d finished jobs", len(ids))
    return jobs_table(), False


def on_clean_log(confirm):
    if not confirm:
        raise gr.Error("Tick 'Confirm' next to the button first.")
    try:
        for h in logger.handlers:
            if isinstance(h, logging.FileHandler):
                h.acquire()
                try:
                    h.stream.seek(0)
                    h.stream.truncate()
                finally:
                    h.release()
    except Exception:
        try:
            open(LOG_PATH, "w").close()
        except OSError:
            pass
    logger.info("Log cleaned")
    return read_log_tail(), False


def on_show_path(v):
    with _settings_lock:
        SETTINGS.show_full_path = bool(v)
    save_settings()
    return jobs_table()


def on_tick():
    return jobs_table(), read_log_tail()


def on_save_net(mode, proxy, ipv4, verify, region, retries):
    with _settings_lock:
        SETTINGS.proxy_mode = mode
        SETTINGS.proxy_url = (proxy or "").strip()
        SETTINGS.force_ipv4 = bool(ipv4)
        SETTINGS.verify_ssl = bool(verify)
        SETTINGS.api_region = region
        SETTINGS.upload_retries = int(retries)
        _normalize_settings(SETTINGS)
    apply_ipv4(SETTINGS.force_ipv4)
    save_settings()
    return "✅ Network settings saved."


def on_test_net(mode, proxy, ipv4, verify, region, retries):
    cfg = dataclasses.replace(get_settings(), proxy_mode=mode, proxy_url=(proxy or "").strip(),
                              force_ipv4=bool(ipv4), verify_ssl=bool(verify), api_region=region)
    apply_ipv4(cfg.force_ipv4)
    lines = []
    try:
        for host in get_hosts(cfg):
            t0 = time.time()
            s = make_session(cfg)
            try:
                r = s.get(host + "/api/app/queue", timeout=(15, 20))
                r.json()
                lines.append(f"- ✅ `{host}` — HTTP {r.status_code}, {time.time() - t0:.2f} s")
            except Exception as e:
                lines.append(f"- ❌ `{host}` — {short(e, 160)}")
            finally:
                s.close()
    finally:
        apply_ipv4(get_settings().force_ipv4)
    if cfg.proxy_mode == "custom" and cfg.proxy_url.lower().startswith("socks"):
        try:
            import socks  # noqa: F401
        except ImportError:
            lines.append("- ⚠️ For SOCKS proxies install: `pip install PySocks` (or `requests[socks]`)")
    return "\n".join(lines)


def on_load():
    s = get_settings()
    load_thread.join(timeout=75)
    return (
        get_token(), s.output_dir, s.max_concurrent_jobs, s.output_format, s.show_full_path,
        s.proxy_mode, s.proxy_url, s.force_ipv4, s.verify_ssl, s.api_region, s.upload_retries,
        gr.update(choices=algo_choices()),
        (f"✅ {len(ALGOS)} algorithms loaded" if ALGOS else "❌ Algorithms not loaded — press 'Reload Algorithms'"),
        selected_text(), jobs_table(), read_log_tail(),
    )


# ================================================================================================
# UI
# ================================================================================================
def build_ui() -> gr.Blocks:
    with gr.Blocks(title="MVSep.com — Web UI") as demo:
        gr.Markdown("# MVSep.com API — Web Interface")

        with gr.Row():
            # ------------------------------------------------------------------ left column
            with gr.Column(scale=4, min_width=420):
                token_box = gr.Textbox(label="API Token (https://mvsep.com/user-api)", type="password")
                with gr.Row():
                    check_btn = gr.Button("Check token / credits", size="sm")
                token_info = gr.Markdown()

                with gr.Accordion("Algorithms Master", open=True):
                    algo_dd = gr.Dropdown(label="Separation Type", choices=[], filterable=True)
                    slots = [gr.Dropdown(label=f"Option {n}", choices=[], visible=False,
                                         allow_custom_value=True, interactive=True)
                             for n in range(1, MAX_FIELDS + 1)]
                    with gr.Row():
                        add_btn = gr.Button("Add Algorithm", variant="primary")
                        rm_btn = gr.Button("Remove last")
                        clr_btn = gr.Button("Clear")
                    selected_box = gr.Textbox(label="Selected Algorithms", lines=5, interactive=False)
                    with gr.Row():
                        reload_btn = gr.Button("Reload Algorithms", size="sm")
                        algo_status = gr.Markdown()

                files_in = gr.File(label="Audio files (drag & drop / select)", file_count="multiple",
                                   type="filepath")
                paths_in = gr.Textbox(
                    label="…or local paths (one per line, no copying; “Copy as path” works)",
                    lines=3, placeholder="D:\\Music\\TILL LINDEMANN - SPORT FREI Cover.flac")
                out_dir_in = gr.Textbox(label="Output Dir")
                with gr.Row():
                    max_jobs_in = gr.Number(label="Max Concurrent Jobs", precision=0, minimum=1)
                    fmt_in = gr.Dropdown(label="Output format", choices=OUTPUT_FORMATS, value="1")
                create_btn = gr.Button("Create Separation", variant="primary", size="lg")
                create_status = gr.Markdown()

                with gr.Accordion("Network: VPN / WARP / proxy / Zapret", open=False):
                    proxy_mode = gr.Dropdown(
                        label="Proxy mode",
                        choices=[("System / environment variables (auto)", "system"),
                                 ("Direct — ignore system proxy", "direct"),
                                 ("Custom proxy", "custom")], value="system")
                    proxy_url = gr.Textbox(label="Custom proxy URL",
                                           placeholder="http://127.0.0.1:8080  |  socks5h://127.0.0.1:1080")
                    force_ipv4 = gr.Checkbox(label="Force IPv4 (helps with some WARP/VPN/IPv6 problems)")
                    verify_ssl = gr.Checkbox(label="Verify SSL certificates (turn off only if a VPN/proxy "
                                                   "substitutes certificates)", value=True)
                    region = gr.Dropdown(label="Preferred API region (others are used as fallback)",
                                         choices=[("Auto (mvsep.com)", "auto"), ("Germany (de)", "de"),
                                                  ("Germany 2 (de2)", "de2"), ("Singapore (sg)", "sg")],
                                         value="auto")
                    retries = gr.Slider(1, 10, step=1, value=4, label="Upload attempts per round")
                    with gr.Row():
                        save_net_btn = gr.Button("Save network settings")
                        test_net_btn = gr.Button("Test connection")
                    net_status = gr.Markdown()

            # ----------------------------------------------------------------- right column
            with gr.Column(scale=6, min_width=520):
                with gr.Row():
                    show_path = gr.Checkbox(label="Show full file path")
                    auto_refresh = gr.Checkbox(label="Auto-refresh", value=True)
                table = gr.Dataframe(
                    headers=["ID", "FileName", "Separation Type", "Status", "Info", "Updated"],
                    datatype=["number", "str", "str", "str", "str", "str"],
                    interactive=False, wrap=True, label="Jobs (click a row to select)")
                with gr.Row():
                    job_id_box = gr.Number(label="Selected job ID", precision=0, scale=1)
                    open_btn = gr.Button("Open Output Folder", scale=2)
                    retry_btn = gr.Button("Retry Selected Job", scale=2)
                    cancel_btn = gr.Button("Cancel Selected Job", scale=2)
                with gr.Row():
                    refresh_btn = gr.Button("Refresh Table")
                    confirm_clean = gr.Checkbox(label="Confirm", value=False, scale=0, min_width=110)
                    clean_table_btn = gr.Button("Clear finished jobs")
                    clean_log_btn = gr.Button("Clean Log")
                log_box = gr.Textbox(label="Application Log", lines=16, max_lines=16, interactive=False,
                                     autoscroll=True)

        timer = gr.Timer(3.0)

        # ---------------------------------------------------------------------------- events
        load_outputs = [token_box, out_dir_in, max_jobs_in, fmt_in, show_path, proxy_mode, proxy_url,
                        force_ipv4, verify_ssl, region, retries, algo_dd, algo_status, selected_box,
                        table, log_box]
        demo.load(on_load, None, load_outputs)

        check_btn.click(on_check_token, token_box, token_info)
        algo_dd.change(on_algo_change, algo_dd, slots)
        add_btn.click(on_add_algo, [algo_dd] + slots, selected_box)
        rm_btn.click(on_remove_last, None, selected_box)
        clr_btn.click(on_clear_algos, None, selected_box)
        reload_btn.click(on_reload_algos, None, [algo_dd, algo_status])

        create_btn.click(on_create, [files_in, paths_in, token_box, out_dir_in, max_jobs_in, fmt_in],
                         [create_status, table])

        table.select(on_table_select, None, job_id_box)
        open_btn.click(on_open_folder, job_id_box, None)
        retry_btn.click(on_retry, job_id_box, table)
        cancel_btn.click(on_cancel, job_id_box, table)
        refresh_btn.click(on_tick, None, [table, log_box])
        clean_table_btn.click(on_clean_table, confirm_clean, [table, confirm_clean])
        clean_log_btn.click(on_clean_log, confirm_clean, [log_box, confirm_clean])
        show_path.change(on_show_path, show_path, table)
        auto_refresh.change(lambda v: gr.Timer(active=bool(v)), auto_refresh, timer)
        timer.tick(on_tick, None, [table, log_box])

        net_inputs = [proxy_mode, proxy_url, force_ipv4, verify_ssl, region, retries]
        save_net_btn.click(on_save_net, net_inputs, net_status)
        test_net_btn.click(on_test_net, net_inputs, net_status)
    return demo


# ================================================================================================
# MAIN
# ================================================================================================
def _algos_background():
    ok, msg = load_algorithms()
    (logger.info if ok else logger.warning)(msg)


load_thread = threading.Thread(target=_algos_background, name="algos", daemon=True)


def main():
    ap = argparse.ArgumentParser(description="MVSep.com Gradio Web UI")
    ap.add_argument("--host", default="127.0.0.1", help="по умолчанию только localhost (в UI есть токен!)")
    ap.add_argument("--port", type=int, default=7862)
    ap.add_argument("--no-browser", action="store_true")
    args = ap.parse_args()

    logger.info("Starting MVSep Web UI...")
    init_db()
    load_settings()
    os.makedirs(get_settings().output_dir, exist_ok=True)
    load_thread.start()
    WORKER.start()
    demo = build_ui()
    try:
        demo.launch(server_name=args.host, server_port=args.port, inbrowser=not args.no_browser,
                    show_error=True)
    finally:
        WORKER.stop()


if __name__ == "__main__":
    main()
