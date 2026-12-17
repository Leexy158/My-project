#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""EchoRead On-Demand Edge-TTS Engine (v8.0)

v8.0 相比 v7.1 的改动：
  1. 逐句情感韵律 (prosody)：每句可单独携带 rate / pitch / volume，
     服务端把相邻且韵律相同的句子合并为一次请求（保留语调上下文），不同韵律分段合成后
     按 48kbps CBR 字节时钟精确拼接 WordBoundary 词轴。
  2. Multilingual 高表现力音源稳定合成：取消串行全局锁，改为 3 路并发信号量；
     单次请求有硬超时，不会无限挂起；edge-tts 内部重试与外层重试不再叠加放大。
  3. 智能线路：网页传来的代理地址不可用时，自动改用用户自己配置过的代理
     （tts_config.json 中的代理 / 上次成功的代理 / 系统代理设置），最后才走直连；
     直连失败时也会自动尝试这些可用代理。代码中不内置任何代理端口。响应中返回实际使用的线路 (route)。
  4. 浏览器提前断开连接 (WinError 10053/10054) 时静默处理，不再刷屏异常栈。
  5. 请求体 UTF-8 容错解码。
  6. 直接双击运行时自动把 echoread-tts:// 唤醒协议注册到本文件。
"""
import argparse
import asyncio
import base64
import inspect
import json
import os
import re
import socket
import subprocess
import sys
import threading
import time
import urllib.request
import warnings
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import parse_qs, urlparse

# 仅在旧版 Python (<3.11) 下启用 Selector 循环；Python 3.12~3.15 使用原生 Proactor 避免 SSL 10053 断连
if sys.platform == "win32" and sys.version_info < (3, 11) and hasattr(asyncio, "WindowsSelectorEventLoopPolicy"):
    with warnings.catch_warnings():
        warnings.simplefilter("ignore", DeprecationWarning)
        asyncio.set_event_loop_policy(asyncio.WindowsSelectorEventLoopPolicy())

SERVER_VERSION = "8.0"
BASE_DIR = (
    os.path.dirname(sys.executable)
    if getattr(sys, "frozen", False)
    else os.path.dirname(os.path.abspath(__file__))
)
CONFIG_PATH = os.path.join(BASE_DIR, "tts_config.json")
LOG_PATH = os.path.join(BASE_DIR, "echoread_tts.log")

if sys.stdout is None or sys.stderr is None:
    _log_fh = open(LOG_PATH, "a", encoding="utf-8", buffering=1)
    sys.stdout = sys.stdout or _log_fh
    sys.stderr = sys.stderr or _log_fh

import edge_tts  # noqa: E402

DEFAULT_CONFIG = {
    "voice": "en-US-AndrewMultilingualNeural",
    "search_keyword": "",
    "proxy": "",
    "last_good_proxy": "",
    "rate": "-5%",
    "port": 18765,
}

def system_proxy_candidates() -> list:
    """读取本机系统代理设置（环境变量 HTTP(S)_PROXY，Windows 下还包括「Internet 选项」中的代理）。
    不内置任何地址或端口，完全取决于用户自己的电脑配置。"""
    out = []
    try:
        proxies = urllib.request.getproxies()
    except Exception:
        proxies = {}
    for key in ("https", "http"):
        p = str(proxies.get(key) or "").strip()
        if p.lower().startswith(("http://", "https://")) or (p and "://" not in p):
            out.append(p)
    return out

FALLBACK_VOICES = [
    {"name": "en-US-AndrewMultilingualNeural", "locale": "en-US", "gender": "Male", "note": "⭐美式男声·高表现力自然对话(推荐)"},
    {"name": "en-US-AvaMultilingualNeural", "locale": "en-US", "gender": "Female", "note": "⭐美式女声·高表现力自然对话(推荐)"},
    {"name": "en-US-BrianMultilingualNeural", "locale": "en-US", "gender": "Male", "note": "⭐美式男声·松弛真实对话腔"},
    {"name": "en-US-EmmaMultilingualNeural", "locale": "en-US", "gender": "Female", "note": "⭐美式女声·亲切灵动对话腔"},
    {"name": "en-GB-RyanNeural", "locale": "en-GB", "gender": "Male", "note": "英式男声·新闻播报腔(经济学人风)"},
    {"name": "en-GB-SoniaNeural", "locale": "en-GB", "gender": "Female", "note": "英式女声·自然清晰"},
    {"name": "en-GB-ThomasNeural", "locale": "en-GB", "gender": "Male", "note": "英式男声·沉稳叙事"},
    {"name": "en-GB-LibbyNeural", "locale": "en-GB", "gender": "Female", "note": "英式女声·轻快亲切"},
    {"name": "en-US-JennyNeural", "locale": "en-US", "gender": "Female", "note": "美式女声·通用自然"},
    {"name": "en-US-GuyNeural", "locale": "en-US", "gender": "Male", "note": "美式男声·新闻播客"},
    {"name": "en-US-AriaNeural", "locale": "en-US", "gender": "Female", "note": "美式女声·富有表现力"},
    {"name": "en-US-AndrewNeural", "locale": "en-US", "gender": "Male", "note": "美式男声·温暖磁性"},
    {"name": "en-AU-NatashaNeural", "locale": "en-AU", "gender": "Female", "note": "澳式女声"},
    {"name": "zh-CN-XiaoxiaoNeural", "locale": "zh-CN", "gender": "Female", "note": "中文女声·晓晓"},
    {"name": "zh-CN-YunxiNeural", "locale": "zh-CN", "gender": "Male", "note": "中文男声·云希"},
]

FALLBACK_NOTES = {v["name"]: v["note"] for v in FALLBACK_VOICES}
_VOICE_CACHE = {"proxy": None, "voices": []}
_COMM_PARAMS = inspect.signature(edge_tts.Communicate).parameters
_SUPPORTS_BOUNDARY_KW = "boundary" in _COMM_PARAMS
_SUPPORTS_PROSODY = "pitch" in _COMM_PARAMS and "volume" in _COMM_PARAMS

# audio-24khz-48kbitrate-mono-mp3 恒定码率 48,000 bps = 精确 6,000 字节/秒
CBR_BYTES_PER_SEC = 6000.0
MAX_BATCH_CHARS = 1200
MAX_PARALLEL = 3
MAX_ATTEMPTS_PER_SEGMENT = 4
SEGMENT_DEADLINE_SEC = 95  # 单段累计重试超过该时长不再发起新尝试（网页端超时为 150s 以上）

_LAST_ACTIVE_TS = time.monotonic()
_ACTIVE_JOBS = 0
_ACTIVE_LOCK = threading.Lock()
_SERVER_REF = None
_ROUTE_STATE = {"session_good": None}  # 本次进程内最近一次成功的线路（"" = 直连）

# 常驻单后台事件循环：避免每次请求销毁循环引发 SSL 10053 中断
_ASYNC_LOOP = asyncio.new_event_loop()
_TTS_SEM = None


def _loop_worker():
    asyncio.set_event_loop(_ASYNC_LOOP)
    _ASYNC_LOOP.run_forever()


threading.Thread(target=_loop_worker, daemon=True).start()


def run_async(coro):
    return asyncio.run_coroutine_threadsafe(coro, _ASYNC_LOOP).result()


def get_tts_sem() -> asyncio.Semaphore:
    global _TTS_SEM
    if _TTS_SEM is None:
        _TTS_SEM = asyncio.Semaphore(MAX_PARALLEL)
    return _TTS_SEM


def touch_activity():
    global _LAST_ACTIVE_TS
    _LAST_ACTIVE_TS = time.monotonic()


def _job_enter():
    global _ACTIVE_JOBS
    with _ACTIVE_LOCK:
        _ACTIVE_JOBS += 1


def _job_leave():
    global _ACTIVE_JOBS
    with _ACTIVE_LOCK:
        _ACTIVE_JOBS = max(0, _ACTIVE_JOBS - 1)
    touch_activity()


# ---------------------------------------------------------------- 配置

_CFG_LOCK = threading.Lock()


def load_config() -> dict:
    cfg = dict(DEFAULT_CONFIG)
    if os.path.exists(CONFIG_PATH):
        try:
            with open(CONFIG_PATH, "r", encoding="utf-8") as f:
                saved = json.load(f)
            if isinstance(saved, dict):
                cfg.update({k: v for k, v in saved.items() if v is not None})
        except (OSError, json.JSONDecodeError):
            pass
    return cfg


def save_config(updates: dict) -> dict:
    with _CFG_LOCK:
        cfg = load_config()
        for key in ("voice", "search_keyword", "proxy", "last_good_proxy", "rate", "port"):
            if key in updates and updates[key] is not None:
                cfg[key] = updates[key]
        try:
            with open(CONFIG_PATH, "w", encoding="utf-8") as f:
                json.dump(cfg, f, ensure_ascii=False, indent=4)
        except OSError:
            pass
        return cfg


# ---------------------------------------------------------------- 协议注册 / 进程管理

def register_windows_protocol(idle_seconds: int = 300) -> str:
    if sys.platform != "win32":
        raise RuntimeError("自定义协议自动注册仅适用于 Windows 系统。")
    import winreg

    if getattr(sys, "frozen", False):
        cmd = f'"{sys.executable}" --daemon --auto-shutdown {idle_seconds} "%1"'
    else:
        py_dir = os.path.dirname(sys.executable)
        pyw = os.path.join(py_dir, "pythonw.exe")
        runner = pyw if os.path.isfile(pyw) else sys.executable
        script = os.path.abspath(__file__)
        cmd = f'"{runner}" "{script}" --daemon --auto-shutdown {idle_seconds} "%1"'

    base_key = r"Software\Classes\echoread-tts"
    with winreg.CreateKey(winreg.HKEY_CURRENT_USER, base_key) as k:
        winreg.SetValueEx(k, "", 0, winreg.REG_SZ, "URL:EchoRead On-Demand TTS")
        winreg.SetValueEx(k, "URL Protocol", 0, winreg.REG_SZ, "")
    with winreg.CreateKey(winreg.HKEY_CURRENT_USER, base_key + r"\shell\open\command") as ck:
        winreg.SetValueEx(ck, "", 0, winreg.REG_SZ, cmd)
    return cmd


def is_port_in_use(host: str, port: int) -> bool:
    try:
        with socket.create_connection((host, port), timeout=0.35):
            return True
    except OSError:
        return False


def get_running_server_version(host: str, port: int) -> str:
    try:
        with urllib.request.urlopen(f"http://{host}:{port}/api/health", timeout=1.0) as resp:
            data = json.loads(resp.read().decode("utf-8"))
            return str(data.get("version") or "")
    except Exception:
        return ""


def shutdown_existing_server(host: str, port: int):
    if not is_port_in_use(host, port):
        return
    try:
        req = urllib.request.Request(f"http://{host}:{port}/api/shutdown", data=b"{}", method="POST")
        urllib.request.urlopen(req, timeout=1.5).read()
    except Exception:
        pass
    for _ in range(30):
        if not is_port_in_use(host, port):
            return
        time.sleep(0.1)


# ---------------------------------------------------------------- 文本 / 韵律

def clean_text_for_tts(text: str) -> str:
    s = str(text or "")
    s = re.sub(r"```.*?```", " ", s, flags=re.DOTALL)
    s = re.sub(r"`([^`]+)`", r"\1", s)
    s = re.sub(r"!\[([^\]]*)\]\([^)]*\)", r"\1", s)
    s = re.sub(r"\[([^\]]+)\]\([^)]*\)", r"\1", s)
    s = re.sub(r"(\*\*|__)(.+?)\1", r"\2", s)
    s = re.sub(r"~~(.+?)~~", r"\1", s)
    s = re.sub(r"^[ \t]*(?:#{2,}[ \t]*|#[ \t]+)|#{2,}", " ", s, flags=re.MULTILINE)
    s = re.sub(r"\*\*+", "", s)
    return re.sub(r"\s+", " ", s).strip()


def _norm_signed(value, unit: str, default: str, lo: int, hi: int) -> str:
    if value is None or value == "":
        return default
    if isinstance(value, (int, float)) and not isinstance(value, bool):
        num = float(value)
    else:
        m = re.match(r"^\s*([+-]?\d+(?:\.\d+)?)\s*(%|hz)?\s*$", str(value), flags=re.IGNORECASE)
        if not m:
            return default
        num = float(m.group(1))
    num = int(round(max(lo, min(hi, num))))
    return f"{num:+d}{unit}"


def norm_rate(v, default="+0%") -> str:
    return _norm_signed(v, "%", default, -50, 100)


def norm_pitch(v, default="+0Hz") -> str:
    return _norm_signed(v, "Hz", default, -50, 50)


def norm_volume(v, default="+0%") -> str:
    return _norm_signed(v, "%", default, -90, 50)


def is_speakable(text: str, voice: str) -> bool:
    if voice.lower().startswith("en-"):
        return bool(re.search(r"[A-Za-z0-9]", text))
    return bool(re.search(r"\w", text, flags=re.UNICODE))


def build_segments(raw_sents: list, voice: str, base: tuple) -> list:
    """按顺序把句子分段：相邻且韵律一致的句子合并为一次合成，保留语调上下文。"""
    segments = []
    for s in raw_sents:
        text = clean_text_for_tts(s.get("en", ""))
        if not text or not is_speakable(text, voice):
            continue
        pr = s.get("prosody") if isinstance(s.get("prosody"), dict) else {}
        key = (
            norm_rate(pr.get("rate"), base[0]),
            norm_pitch(pr.get("pitch"), base[1]),
            norm_volume(pr.get("volume"), base[2]),
        )
        if segments and segments[-1]["key"] == key and len(segments[-1]["text"]) + len(text) + 1 <= MAX_BATCH_CHARS:
            segments[-1]["text"] += "\n" + text
        else:
            segments.append({"key": key, "text": text})
    if not segments:
        fallback = [clean_text_for_tts(s.get("en", "")) for s in raw_sents]
        fallback = [t for t in fallback if t]
        if fallback:
            segments.append({"key": base, "text": "\n".join(fallback)[:MAX_BATCH_CHARS]})
    return segments


def norm_token(s: str) -> str:
    return re.sub(r"[^\w]", "", str(s or "").lower(), flags=re.UNICODE).replace("_", "")


def _token_matches_event(ev_norm: str, target_norm: str) -> bool:
    return bool(ev_norm and target_norm) and (
        ev_norm == target_norm
        or target_norm.startswith(ev_norm)
        or ev_norm.startswith(target_norm)
    )


def align_sentences_with_word_events(raw_sentences: list, word_events: list) -> list:
    total_ev = len(word_events)
    cursor = 0
    prev_end = 0.0
    prev_start = 0.0
    aligned = []

    for idx, item in enumerate(raw_sentences):
        en = str(item.get("en") or "").strip()
        zh = str(item.get("zh") or "").strip()
        sid = item.get("id") or f"sent_{idx}"
        tokens = [
            {"text": m.group(0), "norm": norm_token(m.group(0)), "cs": m.start(), "ce": m.end()}
            for m in re.finditer(r"\S+", en)
        ]
        words_out = []

        for ti, tok in enumerate(tokens):
            t_norm = tok["norm"]
            next_norm = tokens[ti + 1]["norm"] if ti + 1 < len(tokens) else ""

            if not t_norm:
                if cursor < total_ev and not word_events[cursor]["norm"] and word_events[cursor]["text"] == tok["text"]:
                    ev = word_events[cursor]
                    w_start = max(prev_start, ev["start"])
                    w_end = max(w_start + 0.03, ev["end"])
                    cursor += 1
                else:
                    w_start = prev_end
                    w_end = prev_end + 0.04
            else:
                found = -1
                if cursor < total_ev:
                    if _token_matches_event(word_events[cursor]["norm"], t_norm):
                        found = cursor
                    elif not (next_norm and _token_matches_event(word_events[cursor]["norm"], next_norm)):
                        for look in range(cursor + 1, min(total_ev, cursor + 8)):
                            if _token_matches_event(word_events[look]["norm"], t_norm):
                                found = look
                                break

                if found != -1:
                    ev = word_events[found]
                    w_start = max(prev_start, ev["start"])
                    if words_out and words_out[-1]["endTime"] > w_start:
                        words_out[-1]["endTime"] = round(max(words_out[-1]["startTime"] + 0.02, w_start), 3)
                    w_end = max(w_start + 0.03, ev["end"])
                    consumed = ev["norm"]
                    cursor = found + 1
                    while len(consumed) < len(t_norm) and cursor < total_ev:
                        nxt = word_events[cursor]
                        if nxt["norm"] and t_norm[len(consumed):].startswith(nxt["norm"]):
                            consumed += nxt["norm"]
                            w_end = max(w_end, nxt["end"])
                            cursor += 1
                        else:
                            break
                else:
                    w_start = prev_end
                    w_end = prev_end + 0.12

            w_start_r = round(w_start, 3)
            w_end_r = round(max(w_start_r + 0.03, w_end), 3)
            prev_start = w_start_r
            prev_end = w_end_r
            words_out.append({
                "index": ti,
                "text": tok["text"],
                "clean": t_norm,
                "startTime": w_start_r,
                "endTime": w_end_r,
                "charStart": tok["cs"],
                "charEnd": tok["ce"],
            })

        s_start = words_out[0]["startTime"] if words_out else round(prev_end, 3)
        s_end = words_out[-1]["endTime"] if words_out else round(s_start + 0.4, 3)
        aligned.append({
            "id": sid,
            "en": en,
            "zh": zh,
            "startTime": s_start,
            "endTime": s_end,
            "words": words_out,
        })

    return aligned


# ---------------------------------------------------------------- 线路选择

def _proxy_hostport(proxy: str):
    try:
        u = urlparse(proxy if "://" in proxy else f"http://{proxy}")
        if u.hostname and u.port:
            return u.hostname, u.port
    except ValueError:
        pass
    return None


def proxy_alive(proxy: str, timeout: float = 0.4) -> bool:
    hp = _proxy_hostport(proxy)
    if not hp:
        return False
    try:
        with socket.create_connection(hp, timeout=timeout):
            return True
    except OSError:
        return False


def normalize_proxy(p) -> str:
    s = str(p or "").strip()
    if s and "://" not in s:
        s = "http://" + s
    return s.rstrip("/")


def resolve_routes(requested: str) -> list:
    """返回按优先级排序的线路列表（"" 表示直连）。在 HTTP 工作线程中同步调用。"""
    req = normalize_proxy(requested)
    cfg = load_config()
    pool = []
    for p in [cfg.get("last_good_proxy"), cfg.get("proxy"), *system_proxy_candidates()]:
        p = normalize_proxy(p)
        if p and p != req and p not in pool:
            pool.append(p)
    alive_extra = [p for p in pool if proxy_alive(p)]

    if req:
        routes = ([req] if proxy_alive(req) else []) + alive_extra[:2] + [""]
    else:
        routes = [""] + alive_extra[:2]

    # 用户指定的代理可用时严格尊重；否则优先使用本进程内上一次成功的线路
    good = _ROUTE_STATE.get("session_good")
    req_usable = bool(req) and routes and routes[0] == req
    if good is not None and good in routes and not req_usable:
        routes.remove(good)
        routes.insert(0, good)

    seen, ordered = set(), []
    for r in routes:
        if r not in seen:
            seen.add(r)
            ordered.append(r)
    return ordered


def remember_good_route(route: str):
    if _ROUTE_STATE.get("session_good") != route:
        _ROUTE_STATE["session_good"] = route
    if route:
        cfg = load_config()
        if cfg.get("last_good_proxy") != route:
            save_config({"last_good_proxy": route})


def persist_request_prefs(body: dict, cfg: dict, voice: str, rate: str, proxy: str, routes: list):
    """保存网页偏好；代理地址仅在可用时写入，避免用失效端口/直连覆盖配置中可用的代理。"""
    updates = {
        "voice": voice,
        "rate": rate,
        "search_keyword": body.get("search_keyword", cfg.get("search_keyword", "")),
    }
    if proxy and routes and routes[0] == proxy:
        updates["proxy"] = proxy
    save_config(updates)


# ---------------------------------------------------------------- 合成

def _is_fatal_error(exc: Exception) -> bool:
    msg = str(exc)
    if "Invalid voice" in msg or "close code 1007" in msg:
        return True
    return isinstance(exc, (TypeError, ValueError)) and "must" in msg


async def _synthesize_once(text: str, voice: str, key: tuple, proxy: str) -> tuple[bytes, list]:
    kwargs = {"rate": key[0]}
    if _SUPPORTS_PROSODY:
        kwargs["pitch"] = key[1]
        kwargs["volume"] = key[2]
    if proxy:
        kwargs["proxy"] = proxy
    if _SUPPORTS_BOUNDARY_KW:
        kwargs["boundary"] = "WordBoundary"
    if "connect_timeout" in _COMM_PARAMS:
        kwargs["connect_timeout"] = 12
    if "receive_timeout" in _COMM_PARAMS:
        kwargs["receive_timeout"] = 30
    if "max_retries" in _COMM_PARAMS:
        kwargs["max_retries"] = 1

    async def _consume():
        comm = edge_tts.Communicate(text, voice, **kwargs)
        audio_buf = bytearray()
        word_events = []
        async for chunk in comm.stream():
            ctype = chunk.get("type")
            if ctype == "audio":
                audio_buf.extend(chunk["data"])
                touch_activity()
            elif ctype == "WordBoundary":
                st = float(chunk.get("offset", 0)) / 10_000_000.0
                dur = float(chunk.get("duration", 0)) / 10_000_000.0
                txt = str(chunk.get("text") or "")
                word_events.append({
                    "text": txt,
                    "norm": norm_token(txt),
                    "start": st,
                    "end": st + max(0.03, dur),
                })
        if not audio_buf:
            raise RuntimeError("未收到音频数据流 (NoAudioReceived)")
        return bytes(audio_buf), word_events

    hard_timeout = 32 + len(text) / 30.0
    try:
        return await asyncio.wait_for(_consume(), timeout=hard_timeout)
    except asyncio.TimeoutError as exc:
        raise TimeoutError(f"微软语音网关 {int(hard_timeout)}s 内未完成响应 (Timeout)") from exc


async def _synthesize_segment(seg: dict, voice: str, ctx: dict) -> tuple[bytes, list]:
    last_exc = None
    attempts = 0
    tried = []
    started = time.monotonic()
    while attempts < MAX_ATTEMPTS_PER_SEGMENT:
        order = list(ctx["routes"]) or [""]
        for route in order:
            if attempts >= MAX_ATTEMPTS_PER_SEGMENT or (attempts and time.monotonic() - started > SEGMENT_DEADLINE_SEC):
                break
            if tried.count(route) >= 2:
                continue
            attempts += 1
            tried.append(route)
            try:
                async with get_tts_sem():
                    touch_activity()
                    audio, events = await _synthesize_once(seg["text"], voice, seg["key"], route)
                ctx["used"] = route
                ctx.setdefault("used_list", []).append(route)
                if ctx["routes"] and ctx["routes"][0] != route:
                    ctx["routes"].remove(route)
                    ctx["routes"].insert(0, route)
                return audio, events
            except Exception as exc:  # noqa: BLE001
                last_exc = exc
                try:
                    sys.stdout.write(
                        f"[EchoRead-TTS] attempt {attempts} failed route={route or 'direct'} voice={voice} "
                        f"{type(exc).__name__}: {str(exc)[:160]}\n"
                    )
                except Exception:
                    pass
                if _is_fatal_error(exc):
                    raise
                await asyncio.sleep(0.5 * attempts)
        if all(tried.count(r) >= 2 for r in order) or time.monotonic() - started > SEGMENT_DEADLINE_SEC:
            break
    raise last_exc or RuntimeError("合成失败")


async def synthesize_request_async(raw_sents: list, voice: str, base: tuple, routes: list) -> tuple[bytes, list, str]:
    segments = build_segments(raw_sents, voice, base)
    if not segments:
        raise RuntimeError("未提取到可朗读的正文内容")
    ctx = {"routes": list(routes), "used": None}

    results = await asyncio.gather(*[_synthesize_segment(seg, voice, ctx) for seg in segments])

    total_audio = bytearray()
    all_events = []
    for audio, events in results:
        offset_sec = len(total_audio) / CBR_BYTES_PER_SEC
        for ev in events:
            all_events.append({
                "text": ev["text"],
                "norm": ev["norm"],
                "start": offset_sec + ev["start"],
                "end": offset_sec + ev["end"],
            })
        total_audio.extend(audio)
    used_list = ctx.get("used_list") or []
    if used_list:
        used = max(set(used_list), key=used_list.count)
    else:
        used = routes[0] if routes else ""
    return bytes(total_audio), all_events, used


async def fetch_voices_async(routes: list, force_refresh: bool = False) -> tuple[list, bool, str, str]:
    cache_key = routes[0] if routes else ""
    if not force_refresh and _VOICE_CACHE["voices"]:
        return _VOICE_CACHE["voices"], False, "", cache_key
    last_err = None
    for route in routes or [""]:
        try:
            async with get_tts_sem():
                raw_list = await asyncio.wait_for(edge_tts.list_voices(proxy=route or None), timeout=25)
            voices = sorted(
                [
                    {
                        "name": v["ShortName"],
                        "locale": v.get("Locale", ""),
                        "gender": v.get("Gender", ""),
                        "note": FALLBACK_NOTES.get(v["ShortName"], ""),
                    }
                    for v in raw_list
                    if v.get("ShortName")
                ],
                key=lambda x: x["name"],
            )
            _VOICE_CACHE["proxy"] = route
            _VOICE_CACHE["voices"] = voices
            return voices, False, "", route
        except Exception as exc:  # noqa: BLE001
            last_err = exc
    return list(FALLBACK_VOICES), True, format_tts_error(last_err, cache_key), cache_key


def format_tts_error(exc, proxy: str | None) -> str:
    msg = str(exc) if exc else "未知错误"
    ver = getattr(edge_tts, "__version__", "unknown")
    if "403" in msg:
        return f"微软语音服务返回 403 拒绝（edge-tts {ver}），建议切换代理节点后重试。({msg})"
    if "Invalid voice" in msg or "close code 1007" in msg:
        return f"音源名称无效或当前 edge-tts {ver} 不支持该音源。({msg})"
    if proxy and (
        "127.0.0.1" in msg
        or "localhost" in msg
        or "ProxyConnectionError" in type(exc).__name__
        or "WinError 10061" in msg
    ):
        return f"无法连接本地代理 ({proxy})，请确认代理软件已开启且端口一致。({msg})"
    if "speech.platform.bing.com" in msg or "10053" in msg or "10054" in msg:
        return f"连接微软语音服务器时加密隧道中断（已自动切换线路重试仍失败），建议在代理软件中切换一个延迟更稳的节点再试。({msg})"
    return msg


def extract_document_bytes(filename: str, raw_bytes: bytes) -> str:
    ext = os.path.splitext(filename or "")[1].lower()
    if ext == ".docx":
        import io
        from docx import Document

        doc = Document(io.BytesIO(raw_bytes))
        return "\n".join(p.text.strip() for p in doc.paragraphs if p.text.strip())

    text = raw_bytes.decode("utf-8", errors="ignore")
    if ext in (".html", ".htm"):
        try:
            import html2text

            h = html2text.HTML2Text()
            h.body_width = 0
            h.ignore_images = True
            return h.handle(text).strip()
        except ImportError:
            from bs4 import BeautifulSoup

            soup = BeautifulSoup(text, "html.parser")
            for tag in soup(["script", "style"]):
                tag.decompose()
            return "\n".join(ln.strip() for ln in soup.get_text("\n").splitlines() if ln.strip())
    return text.strip()


# ---------------------------------------------------------------- HTTP

class EchoReadTTSHandler(BaseHTTPRequestHandler):
    def log_message(self, fmt, *args):
        try:
            sys.stdout.write(f"[EchoRead-TTS] {fmt % args}\n")
        except Exception:
            pass

    def _send_cors_headers(self):
        self.send_header("Access-Control-Allow-Origin", "*")
        self.send_header("Access-Control-Allow-Methods", "GET, POST, OPTIONS")
        self.send_header("Access-Control-Allow-Headers", "Content-Type")
        self.send_header("Access-Control-Allow-Private-Network", "true")

    def _send_json(self, payload: dict, status: int = 200):
        touch_activity()
        raw = json.dumps(payload, ensure_ascii=False).encode("utf-8")
        try:
            self.send_response(status)
            self._send_cors_headers()
            self.send_header("Content-Type", "application/json; charset=utf-8")
            self.send_header("Content-Length", str(len(raw)))
            self.end_headers()
            self.wfile.write(raw)
        except (ConnectionAbortedError, ConnectionResetError, BrokenPipeError):
            # 浏览器已取消请求（超时/刷新页面），静默丢弃
            self.close_connection = True

    def do_OPTIONS(self):
        touch_activity()
        try:
            self.send_response(204)
            self._send_cors_headers()
            self.end_headers()
        except (ConnectionAbortedError, ConnectionResetError, BrokenPipeError):
            self.close_connection = True

    def do_GET(self):
        touch_activity()
        parsed = urlparse(self.path)
        if parsed.path == "/api/health":
            self._send_json({
                "ok": True,
                "service": "echoread-tts",
                "version": SERVER_VERSION,
                "edgeTtsVersion": getattr(edge_tts, "__version__", "unknown"),
                "supportsWordBoundary": _SUPPORTS_BOUNDARY_KW,
                "features": {
                    "prosody": _SUPPORTS_PROSODY,
                    "parallel": MAX_PARALLEL,
                    "smartRoute": True,
                    "multilingual": True,
                },
                "route": {"sessionGood": _ROUTE_STATE.get("session_good")},
                "config": load_config(),
            })
            return

        if parsed.path == "/api/routes":
            qs = parse_qs(parsed.query)
            req = qs.get("proxy", [""])[0]
            self._send_json({"ok": True, "routes": resolve_routes(req)})
            return

        if parsed.path == "/api/voices":
            qs = parse_qs(parsed.query)
            cfg = load_config()
            proxy = normalize_proxy(qs.get("proxy", [cfg.get("proxy", "")])[0])
            refresh = qs.get("refresh", ["0"])[0] == "1"
            routes = resolve_routes(proxy)
            if "proxy" in qs and proxy and routes and routes[0] == proxy:
                save_config({"proxy": proxy})
            voices, is_fallback, err_msg, used = run_async(fetch_voices_async(routes, refresh))
            self._send_json({
                "ok": True,
                "fallback": is_fallback,
                "error": err_msg,
                "voices": voices,
                "route": {"requested": proxy, "used": used, "switched": used != proxy},
                "config": load_config(),
            })
            return

        self._send_json({"ok": False, "error": "Not Found"}, 404)

    def do_POST(self):
        touch_activity()
        parsed = urlparse(self.path)

        if parsed.path == "/api/shutdown":
            self._send_json({"ok": True})
            if _SERVER_REF:
                threading.Thread(target=_SERVER_REF.shutdown, daemon=True).start()
            return

        length = int(self.headers.get("Content-Length") or 0)
        try:
            raw_body = self.rfile.read(length) if length > 0 else b""
            body = json.loads(raw_body.decode("utf-8", errors="replace")) if raw_body else {}
            if not isinstance(body, dict):
                raise ValueError("body must be object")
        except (json.JSONDecodeError, ValueError):
            self._send_json({"ok": False, "error": "无效的 JSON 请求体"}, 400)
            return

        cfg = load_config()
        voice = str(body.get("voice") or cfg.get("voice") or "en-US-AndrewMultilingualNeural").strip()
        base = (
            norm_rate(body.get("rate") or cfg.get("rate") or "+0%"),
            norm_pitch(body.get("pitch")),
            norm_volume(body.get("volume")),
        )
        proxy_raw = body.get("proxy", cfg.get("proxy", ""))
        proxy = normalize_proxy(proxy_raw if proxy_raw is not None else "")

        if parsed.path == "/api/preview":
            sample = clean_text_for_tts(
                body.get("text")
                or "As the cost of digital production drops toward zero, human taste becomes indispensable."
            )[:320]
            # strictRoute: 网页「诊断连通性」按钮需要实测指定线路本身，不做自动切换
            routes = [proxy] if body.get("strictRoute") else resolve_routes(proxy)
            persist_request_prefs(body, cfg, voice, base[0], proxy, routes)
            _job_enter()
            try:
                mp3_bytes, _, used = run_async(
                    synthesize_request_async([{"en": sample, "prosody": body.get("prosody")}], voice, base, routes)
                )
                if not body.get("strictRoute"):
                    remember_good_route(used)
                self._send_json({
                    "ok": True,
                    "audioMime": "audio/mpeg",
                    "audioBase64": base64.b64encode(mp3_bytes).decode("ascii"),
                    "route": {"requested": proxy, "used": used, "switched": used != proxy},
                })
            except Exception as exc:  # noqa: BLE001
                self._send_json({"ok": False, "error": format_tts_error(exc, proxy or None)}, 500)
            finally:
                _job_leave()
            return

        if parsed.path == "/api/synthesize":
            raw_sents = body.get("sentences") or []
            if not isinstance(raw_sents, list) or not raw_sents:
                plain = clean_text_for_tts(body.get("text") or "")
                if not plain:
                    self._send_json({"ok": False, "error": "待合成文本为空"}, 400)
                    return
                raw_sents = [{"id": "sent_0", "en": plain, "zh": ""}]
            raw_sents = [s for s in raw_sents if isinstance(s, dict)]

            if not any(str(s.get("en", "")).strip() for s in raw_sents):
                self._send_json({"ok": False, "error": "未提取到可朗读的英文/正文句段"}, 400)
                return

            routes = resolve_routes(proxy)
            persist_request_prefs(body, cfg, voice, base[0], proxy, routes)

            _job_enter()
            try:
                mp3_bytes, word_events, used = run_async(
                    synthesize_request_async(raw_sents, voice, base, routes)
                )
                remember_good_route(used)
                has_wb = len(word_events) > 0
                aligned_sents = align_sentences_with_word_events(raw_sents, word_events) if has_wb else raw_sents
                duration = round(len(mp3_bytes) / CBR_BYTES_PER_SEC, 3)
                self._send_json({
                    "ok": True,
                    "voice": voice,
                    "rate": base[0],
                    "audioMime": "audio/mpeg",
                    "audioSize": len(mp3_bytes),
                    "audioBase64": base64.b64encode(mp3_bytes).decode("ascii"),
                    "hasWordBoundaries": has_wb,
                    "wordBoundaryCount": len(word_events),
                    "duration": duration,
                    "sentences": aligned_sents,
                    "route": {"requested": proxy, "used": used, "switched": used != proxy},
                })
            except Exception as exc:  # noqa: BLE001
                self._send_json({"ok": False, "error": format_tts_error(exc, proxy or None)}, 500)
            finally:
                _job_leave()
            return

        if parsed.path == "/api/extract-file":
            fname = str(body.get("fileName") or "doc.txt")
            b64 = str(body.get("fileBase64") or "")
            try:
                extracted = extract_document_bytes(fname, base64.b64decode(b64))
                self._send_json({"ok": True, "text": extracted})
            except Exception as exc:  # noqa: BLE001
                self._send_json({"ok": False, "error": f"解析文档失败 ({fname}): {exc}"}, 500)
            return

        self._send_json({"ok": False, "error": "Not Found"}, 404)


class QuietThreadingHTTPServer(ThreadingHTTPServer):
    daemon_threads = True

    def handle_error(self, request, client_address):
        exc = sys.exc_info()[1]
        if isinstance(exc, (ConnectionAbortedError, ConnectionResetError, BrokenPipeError)):
            return
        super().handle_error(request, client_address)


def main():
    global _SERVER_REF
    cfg = load_config()
    ap = argparse.ArgumentParser(description="EchoRead On-Demand Edge-TTS Engine v8")
    ap.add_argument("protocol_url", nargs="?", default="")
    ap.add_argument("--host", default="127.0.0.1")
    ap.add_argument("--port", type=int, default=int(cfg.get("port") or 18765))
    ap.add_argument("--auto-shutdown", type=int, default=300)
    ap.add_argument("--daemon", action="store_true")
    ap.add_argument("--install", action="store_true")
    ap.add_argument("--foreground", action="store_true", help="在当前控制台前台运行（调试用）")
    args, _ = ap.parse_known_args()

    if args.install:
        shutdown_existing_server(args.host, args.port)
        cmd = register_windows_protocol(args.auto_shutdown or 300)
        print(f"✅ 已注册 Windows 按需静默唤醒协议 (echoread-tts://) -> v{SERVER_VERSION}\n   绑定指令: {cmd}")
        return

    is_bg = args.daemon or bool(args.protocol_url) or ("pythonw" in os.path.basename(sys.executable).lower())

    # 直接双击脚本时：把唤醒协议注册到本文件 → 通知旧后台进程退出 → 无黑窗热启动新版后台进程
    if not is_bg and not args.foreground and sys.platform == "win32" and not getattr(sys, "frozen", False):
        try:
            register_windows_protocol(args.auto_shutdown or 300)
        except Exception:
            pass
        shutdown_existing_server(args.host, args.port)
        pyw = os.path.join(os.path.dirname(sys.executable), "pythonw.exe")
        if os.path.isfile(pyw):
            subprocess.Popen(
                [pyw, os.path.abspath(__file__), "--daemon", "--auto-shutdown", str(args.auto_shutdown or 300)],
                creationflags=0x08000000,
            )
            print(f"✅ EchoRead TTS v{SERVER_VERSION} 已在后台启动 (http://{args.host}:{args.port})，唤醒协议已指向本文件。")
            return

    if is_port_in_use(args.host, args.port):
        if get_running_server_version(args.host, args.port) == SERVER_VERSION:
            return
        shutdown_existing_server(args.host, args.port)

    save_config({"port": args.port})
    server = QuietThreadingHTTPServer((args.host, args.port), EchoReadTTSHandler)
    _SERVER_REF = server
    touch_activity()

    if args.auto_shutdown > 0:
        def _idle_watchdog():
            while True:
                time.sleep(10)
                if _ACTIVE_JOBS == 0 and (time.monotonic() - _LAST_ACTIVE_TS) > args.auto_shutdown:
                    server.shutdown()
                    break

        threading.Thread(target=_idle_watchdog, daemon=True).start()

    try:
        server.serve_forever()
    except KeyboardInterrupt:
        pass
    finally:
        server.server_close()


if __name__ == "__main__":
    main()
