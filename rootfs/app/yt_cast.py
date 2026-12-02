import json
import logging
import os
from pathlib import Path
import random
import re
import socket
import subprocess
import threading
import time
from typing import Any, Callable, Dict, List, Optional
import urllib.error
import urllib.parse
import urllib.request
import uuid

logger = logging.getLogger("AudioStreamBridge")

SSDP_ADDR = "239.255.255.250"
SSDP_PORT = 1900

LOUNGE_SCREEN_URL = "https://www.youtube.com/api/lounge/pairing/generate_screen_id"
LOUNGE_TOKEN_URL = "https://www.youtube.com/api/lounge/pairing/get_lounge_token_batch"
LOUNGE_CODE_URL = "https://www.youtube.com/api/lounge/pairing/get_pairing_code?ctx=pair"
LOUNGE_REGISTER_URL = "https://www.youtube.com/api/lounge/pairing/register_pairing_code"
LOUNGE_BC_URL = "https://www.youtube.com/api/lounge/bc/bind"

DATA_DIR = Path("/data")
MDX_CONTEXT_FILE = DATA_DIR / "yt_mdx_context.json"
POT_SERVER_URL = os.getenv("YTM_POT_SERVER_URL", "http://127.0.0.1:4416")

SCREEN_APP = "ytcr"
BRAND = "AudioStreamBridge"
MODEL = "ASB-2.2"

# BrowserChannel incoming frame regex (matching yt-cast-receiver Message.parseIncoming)
_BC_MSG_RE = re.compile(r'\[(\d+),\["([^"]+)"(?:,(.*?))?\]\]')


def _gen_zx() -> str:
    return uuid.uuid4().hex[:12]


def _gen_rid() -> int:
    return random.randint(41000, 49999)


def _format_pairing_code(raw_code: str) -> str:
    clean = re.sub(r"\s+", "", raw_code.strip().replace('"', ""))
    if len(clean) == 12:
        return f"{clean[0:3]} {clean[3:6]} {clean[6:9]} {clean[9:12]}"
    return clean


def _load_mdx_store() -> Dict[str, Any]:
    if not MDX_CONTEXT_FILE.exists():
        return {}
    try:
        data = json.loads(MDX_CONTEXT_FILE.read_text(encoding="utf-8"))
        if isinstance(data, dict):
            return data
    except Exception as e:
        logger.debug(f"MDX 컨텍스트 로드 실패: {e}")
    return {}


def _save_mdx_store(store: Dict[str, Any]) -> None:
    try:
        DATA_DIR.mkdir(parents=True, exist_ok=True)
        MDX_CONTEXT_FILE.write_text(json.dumps(store, ensure_ascii=False, indent=2), encoding="utf-8")
    except Exception as e:
        logger.debug(f"MDX 컨텍스트 저장 실패: {e}")


class LoungeSession:
    """개별 클라이언트(YouTube: theme='cl', YouTube Music: theme='m')용 영속 YouTube Lounge 세션"""

    def __init__(
        self,
        theme: str,
        client_name: str,
        speaker_name: str,
        on_message: Callable[["LoungeSession", int, str, Any], None],
    ):
        self.theme = theme
        self.client_name = client_name
        self.speaker_name = speaker_name
        self.on_message = on_message

        self.screen_id: str = ""
        self.device_id: str = ""
        self.lounge_token: str = ""
        self.token_refresh_at: float = 0.0
        self.session_id: str = ""
        self.gsession_id: str = ""
        self.aid: int = 3
        self.rid: int = _gen_rid()
        self.ofs: int = 0

        self.connected_senders: List[Dict[str, Any]] = []
        self.is_bound: bool = False
        self._running = False
        self._send_lock = threading.Lock()
        self._thread: Optional[threading.Thread] = None

        self._device_info_json = json.dumps({
            "brand": BRAND,
            "model": MODEL,
            "year": 0,
            "os": "Linux",
            "osVersion": "6.0",
            "chipset": "",
            "clientName": "TVHTML5",
            "dialAdditionalDataSupportLevel": "unsupported",
            "mdxDialServerType": "MDX_DIAL_SERVER_TYPE_UNKNOWN",
        }, separators=(",", ":"))

        self._load_persisted_context()

    def _load_persisted_context(self) -> None:
        store = _load_mdx_store()
        ctx = store.get(self.theme, {})
        if isinstance(ctx, dict):
            self.screen_id = ctx.get("screen_id", "") or ""
            self.device_id = ctx.get("device_id", "") or ""
        if not self.device_id:
            self.device_id = str(uuid.uuid4())
            self._persist_context()

    def _persist_context(self) -> None:
        store = _load_mdx_store()
        store[self.theme] = {
            "screen_id": self.screen_id,
            "device_id": self.device_id,
        }
        _save_mdx_store(store)

    def start(self) -> None:
        if self._running:
            return
        self._running = True
        self._thread = threading.Thread(
            target=self._run_loop,
            name=f"Lounge-{self.theme}",
            daemon=True,
        )
        self._thread.start()

    def stop(self) -> None:
        self._running = False
        if self.is_bound:
            try:
                self.send_message("loungeScreenDisconnected", {})
            except Exception:
                pass
        self.is_bound = False

    def _common_params(self) -> Dict[str, str]:
        return {
            "device": "LOUNGE_SCREEN",
            "id": self.device_id,
            "obfuscatedGaiaId": "",
            "name": self.speaker_name,
            "app": SCREEN_APP,
            "theme": self.theme,
            "capabilities": "dsp,mic,dpa,ntb",
            "cst": "m",
            "mdxVersion": "2",
            "loungeIdToken": self.lounge_token,
            "VER": "8",
            "v": "2",
            "zx": _gen_zx(),
            "t": "1",
        }

    def _generate_screen_id(self) -> str:
        req = urllib.request.Request(
            LOUNGE_SCREEN_URL,
            headers={"User-Agent": "Mozilla/5.0 (SMART-TV; Linux; Tizen 6.0) AppleWebKit/537.36"},
        )
        with urllib.request.urlopen(req, timeout=15) as resp:
            return resp.read().decode("utf-8", errors="ignore").strip().replace('"', "")

    def _fetch_lounge_token(self) -> Dict[str, Any]:
        data = urllib.parse.urlencode({"screen_ids": self.screen_id}).encode("utf-8")
        req = urllib.request.Request(
            LOUNGE_TOKEN_URL,
            data=data,
            headers={
                "User-Agent": "Mozilla/5.0 (SMART-TV; Linux; Tizen 6.0) AppleWebKit/537.36",
                "Content-Type": "application/x-www-form-urlencoded",
            },
        )
        with urllib.request.urlopen(req, timeout=15) as resp:
            tok_json = json.loads(resp.read().decode("utf-8"))
            screens = tok_json.get("screens", [])
            if not screens or not screens[0].get("loungeToken"):
                raise ValueError(f"Empty loungeToken response: {tok_json}")
            return screens[0]

    def _init_session(self) -> None:
        self.session_id = ""
        self.gsession_id = ""
        self.aid = 3
        self.rid = _gen_rid()
        self.ofs = 0
        self.is_bound = False

        if not self.screen_id:
            self.screen_id = self._generate_screen_id()
            self._persist_context()

        try:
            tok_info = self._fetch_lounge_token()
        except Exception as e:
            logger.warning(f"[{self.client_name}] 저장된 Screen ID({self.screen_id}) 토큰 발급 실패({e}) -> 신규 발급")
            self.screen_id = self._generate_screen_id()
            self._persist_context()
            tok_info = self._fetch_lounge_token()

        self.lounge_token = tok_info["loungeToken"]
        refresh_ms = int(tok_info.get("refreshIntervalInMillis") or 43200000)
        # 최대 12시간, 최소 10분 주기로 토큰 갱신
        refresh_sec = max(600.0, min(refresh_ms / 1000.0, 43200.0))
        self.token_refresh_at = time.monotonic() + refresh_sec

        params = self._common_params()
        params["deviceInfo"] = self._device_info_json
        params["RID"] = str(self.rid)
        params["CVER"] = "1"
        self.rid += 1

        url = f"{LOUNGE_BC_URL}?{urllib.parse.urlencode(params)}"
        req = urllib.request.Request(
            url,
            data=b"count=0",
            headers={
                "User-Agent": "Mozilla/5.0 (SMART-TV; Linux; Tizen 6.0) AppleWebKit/537.36",
                "Content-Type": "application/x-www-form-urlencoded",
            },
        )
        with urllib.request.urlopen(req, timeout=15) as resp:
            body = resp.read().decode("utf-8", errors="ignore")

        msgs = self._parse_messages(body)
        for aid, name, payload in msgs:
            self.aid = max(self.aid, aid)
            if name == "c" and isinstance(payload, list) and payload:
                self.session_id = str(payload[0])
            elif name == "S" and isinstance(payload, str):
                self.gsession_id = payload
            elif name == "loungeStatus":
                self.on_message(self, aid, name, payload)

        if not self.session_id or not self.gsession_id:
            raise RuntimeError(f"[{self.client_name}] SID/GSID 파싱 실패: {body[:250]}")

        self.is_bound = True
        logger.info(
            f"[{self.client_name}] Lounge 바인드 완료 (theme={self.theme}, "
            f"screen_id={self.screen_id}, SID={self.session_id}, GSID={self.gsession_id[:8]}...)"
        )

    @staticmethod
    def _extract_from_json_array(arr: Any) -> List[tuple]:
        parsed: List[tuple] = []
        if not isinstance(arr, list):
            return parsed
        for entry in arr:
            if not (isinstance(entry, list) and len(entry) >= 2 and isinstance(entry[0], int) and isinstance(entry[1], list) and entry[1]):
                continue
            aid = entry[0]
            cmd_arr = entry[1]
            name = str(cmd_arr[0])
            if len(cmd_arr) == 1:
                payload: Any = {}
            elif len(cmd_arr) == 2:
                payload = cmd_arr[1]
            else:
                payload = cmd_arr[1:]
            parsed.append((aid, name, payload))
        return parsed

    @classmethod
    def _parse_messages(cls, text: str) -> List[tuple]:
        # 1. BrowserChannel 길이 접두사 기반 JSON 블록 파싱 우선 (한글/이스케이프/멀티라인 완벽 대응)
        parsed: List[tuple] = []
        buf = ""
        for raw_line in text.splitlines():
            stripped = raw_line.strip()
            if not stripped:
                continue
            if not buf and stripped.isdigit():
                continue
            buf += raw_line
            try:
                arr = json.loads(buf)
                parsed.extend(cls._extract_from_json_array(arr))
                buf = ""
            except json.JSONDecodeError:
                continue
        if parsed:
            return parsed

        # 2. Fallback: regex 파싱
        clean = text.replace("\r", "").replace("\n", "")
        for m in _BC_MSG_RE.finditer(clean):
            aid = int(m.group(1))
            name = m.group(2)
            raw_payload = m.group(3)
            payload: Any = {}
            if raw_payload is not None and raw_payload.strip() != "":
                try:
                    arr = json.loads(f"[{raw_payload}]")
                    payload = arr[0] if (isinstance(arr, list) and len(arr) == 1) else arr
                except Exception:
                    payload = raw_payload
            parsed.append((aid, name, payload))
        return parsed

    def _run_loop(self) -> None:
        while self._running:
            try:
                if not self.is_bound or time.monotonic() >= self.token_refresh_at:
                    self._init_session()

                params = self._common_params()
                params["RID"] = "rpc"
                params["SID"] = self.session_id
                params["CI"] = "0"
                params["AID"] = str(self.aid)
                params["gsessionid"] = self.gsession_id
                params["TYPE"] = "xmlhttp"

                url = f"{LOUNGE_BC_URL}?{urllib.parse.urlencode(params)}"
                req = urllib.request.Request(
                    url,
                    headers={"User-Agent": "Mozilla/5.0 (SMART-TV; Linux; Tizen 6.0) AppleWebKit/537.36"},
                )

                with urllib.request.urlopen(req, timeout=65) as resp:
                    frame_buf = ""
                    for raw_line in resp:
                        if not self._running:
                            break
                        line = raw_line.decode("utf-8", errors="ignore")
                        stripped = line.strip()
                        if not stripped:
                            continue

                        # BrowserChannel 길이 헤더 라인(숫자만 있는 줄)은 버퍼가 비어있을 때 스킵
                        if not frame_buf and stripped.isdigit():
                            continue

                        frame_buf += line
                        msgs: List[tuple] = []
                        try:
                            arr = json.loads(frame_buf)
                            msgs = self._extract_from_json_array(arr)
                            frame_buf = ""
                        except json.JSONDecodeError:
                            if len(frame_buf) > 131072:
                                msgs = self._parse_messages(frame_buf)
                                frame_buf = ""
                            else:
                                continue

                        if not msgs:
                            continue

                        for aid, name, payload in msgs:
                            self.aid = max(self.aid, aid)
                            if name == "noop":
                                continue
                            logger.info(f"[{self.client_name}] [Lounge 수신] AID={aid} cmd={name} payload={str(payload)[:220]}")
                            try:
                                self.on_message(self, aid, name, payload)
                            except Exception as cb_err:
                                logger.error(f"[{self.client_name}] Lounge 메시지 처리 오류({name}): {cb_err}")

            except socket.timeout:
                continue
            except urllib.error.HTTPError as he:
                logger.warning(f"[{self.client_name}] Lounge Back-channel HTTP {he.code} -> 세션 즉시 재수립")
                self.is_bound = False
                time.sleep(2)
            except Exception as e:
                if self._running:
                    logger.warning(f"[{self.client_name}] Lounge 연결 재시도 대기: {e}")
                    if "reset" in str(e).lower() or "closed" in str(e).lower():
                        pass
                    else:
                        self.is_bound = False
                    time.sleep(3)

    def send_message(self, cmd_name: str, extra_params: Dict[str, Any], aid: Optional[int] = None) -> bool:
        if not self.is_bound or not self.session_id or not self.gsession_id:
            return False
        with self._send_lock:
            if aid is not None:
                self.aid = max(self.aid, aid)
            else:
                self.aid += 1

            params = self._common_params()
            params["deviceInfo"] = self._device_info_json
            params["SID"] = self.session_id
            params["RID"] = str(self.rid)
            params["AID"] = str(self.aid)
            params["gsessionid"] = self.gsession_id
            self.rid += 1

            form_data: Dict[str, str] = {
                "count": "1",
                "ofs": str(self.ofs),
                "req0__sc": cmd_name,
            }
            for k, v in extra_params.items():
                if v is not None:
                    form_data[f"req0_{k}"] = str(v)
            self.ofs += 1

            url = f"{LOUNGE_BC_URL}?{urllib.parse.urlencode(params)}"
            payload = urllib.parse.urlencode(form_data).encode("utf-8")
            req = urllib.request.Request(
                url,
                data=payload,
                headers={
                    "User-Agent": "Mozilla/5.0 (SMART-TV; Linux; Tizen 6.0) AppleWebKit/537.36",
                    "Content-Type": "application/x-www-form-urlencoded",
                },
            )
            try:
                with urllib.request.urlopen(req, timeout=8) as resp:
                    resp.read()
                return True
            except urllib.error.HTTPError as he:
                logger.warning(f"[{self.client_name}] Lounge 전송 오류({cmd_name}): HTTP {he.code}")
                if he.code in (400, 401, 404, 410):
                    self.is_bound = False
                return False
            except Exception as e:
                logger.debug(f"[{self.client_name}] Lounge 전송 예외({cmd_name}): {e}")
                return False

    def register_pairing_code(self, pairing_code: str) -> bool:
        """스마트폰 DIAL POST /apps/YouTube 의 pairingCode를 현재 테마 세션에 등록"""
        if not self.screen_id:
            logger.warning(f"[{self.client_name}] screen_id 미준비로 pairingCode 등록 지연")
            return False
        try:
            data = urllib.parse.urlencode({
                "access_type": "permanent",
                "app": SCREEN_APP,
                "pairing_code": pairing_code,
                "screen_id": self.screen_id,
                "screen_name": self.speaker_name,
                "device_id": self.device_id,
            }).encode("utf-8")
            req = urllib.request.Request(
                LOUNGE_REGISTER_URL,
                data=data,
                headers={
                    "User-Agent": "Mozilla/5.0 (SMART-TV; Linux; Tizen 6.0) AppleWebKit/537.36",
                    "Content-Type": "application/x-www-form-urlencoded",
                },
            )
            with urllib.request.urlopen(req, timeout=10) as resp:
                resp.read()
            logger.info(f"[{self.client_name}] 스마트폰 DIAL pairingCode 등록 성공: {pairing_code}")
            return True
        except Exception as e:
            logger.error(f"[{self.client_name}] pairingCode 등록 실패: {e}")
            return False

    def fetch_manual_pairing_code(self) -> str:
        """TV 코드 수동 연결용 12자리 페어링 코드 발급 (세션 유지한 채 코드만 갱신)"""
        if not self.screen_id or not self.lounge_token:
            return ""
        data = urllib.parse.urlencode({
            "access_type": "permanent",
            "app": SCREEN_APP,
            "lounge_token": self.lounge_token,
            "screen_id": self.screen_id,
            "screen_name": self.speaker_name,
            "device_id": self.device_id,
        }).encode("utf-8")
        req = urllib.request.Request(
            LOUNGE_CODE_URL,
            data=data,
            headers={
                "User-Agent": "Mozilla/5.0 (SMART-TV; Linux; Tizen 6.0) AppleWebKit/537.36",
                "Content-Type": "application/x-www-form-urlencoded",
            },
        )
        with urllib.request.urlopen(req, timeout=10) as resp:
            return _format_pairing_code(resp.read().decode("utf-8", errors="ignore"))


class YouTubeCastService:
    def __init__(
        self,
        host_ip: str,
        http_port: int = 8099,
        speaker_name: str = "Audio Stream Bridge",
        device_uuid: Optional[str] = None,
        on_playback_state_change: Optional[Callable[[Dict[str, Any]], None]] = None,
        on_audio_chunk: Optional[Callable[[bytes], None]] = None,
        on_volume_change: Optional[Callable[[int], None]] = None,
    ):
        self.host_ip = host_ip
        self.http_port = http_port
        self.speaker_name = speaker_name
        self.device_uuid = device_uuid or str(uuid.uuid4())
        self.on_playback_state_change = on_playback_state_change
        self.on_audio_chunk = on_audio_chunk
        self.on_volume_change = on_volume_change

        store = _load_mdx_store()
        self.app_pid: str = store.get("app_pid") or str(uuid.uuid4())
        if store.get("app_pid") != self.app_pid:
            store["app_pid"] = self.app_pid
            _save_mdx_store(store)

        # YouTube(theme='cl') & YouTube Music(theme='m') 이중 세션 동시 운용
        self.sessions: Dict[str, LoungeSession] = {
            "cl": LoungeSession("cl", "YouTube", speaker_name, self._handle_lounge_message),
            "m": LoungeSession("m", "YouTube Music", speaker_name, self._handle_lounge_message),
        }
        self.active_session: Optional[LoungeSession] = None
        self.pairing_code: str = ""

        # 재생 및 플레이리스트 큐 상태
        self.current_video_id: Optional[str] = None
        self.current_stream_url: Optional[str] = None
        self.current_cpn: str = "asb_cast"
        self.playlist_ids: List[str] = []
        self.playlist_index: int = 0
        self.playlist_id: str = ""
        self.ctt: str = ""
        self.player_status: int = -1  # -1: IDLE, 1: PLAYING, 2: PAUSED, 3: LOADING, 4: STOPPED
        self.play_started_ts: float = 0.0
        self.start_offset_sec: float = 0.0
        self.last_position_sec: float = 0.0
        self.current_volume: int = 20
        self.is_muted: bool = False

        self.current_metadata: Dict[str, Any] = {
            "title": "대기 중",
            "author": "YouTube Cast 대기 중",
            "thumbnail": "",
            "duration": 0,
            "is_playing": False,
            "client": "YouTube",
        }

        self._ssdp_thread: Optional[threading.Thread] = None
        self._pairing_code_thread: Optional[threading.Thread] = None
        self._ytdlp_proc: Optional[subprocess.Popen] = None
        self._ffmpeg_proc: Optional[subprocess.Popen] = None
        self._play_generation: int = 0
        self._running = False
        self._lock = threading.RLock()
        self._pot_server_checked_at: float = 0.0
        self._pot_server_available: bool = False

    def start(self) -> None:
        self._running = True
        logger.info(
            f"YouTube & YouTube Music Cast/DIAL 서비스 시작 "
            f"(Host: {self.host_ip}:{self.http_port}, UUID: {self.device_uuid})"
        )

        # 1. SSDP DIAL M-SEARCH 리스너
        self._ssdp_thread = threading.Thread(target=self._ssdp_listener_worker, daemon=True)
        self._ssdp_thread.start()

        # 2. YouTube('cl') & YouTube Music('m') 이중 Lounge 세션 시작
        for sess in self.sessions.values():
            sess.start()

        # 3. 수동 TV 페어링 코드 갱신 스레드 (5분 주기, 세션 끊지 않음)
        self._pairing_code_thread = threading.Thread(target=self._pairing_code_worker, daemon=True)
        self._pairing_code_thread.start()

    def stop(self) -> None:
        self._running = False
        self.stop_playback(notify_lounge=False)
        for sess in self.sessions.values():
            sess.stop()

    def _check_pot_server(self) -> bool:
        now = time.monotonic()
        if now - self._pot_server_checked_at < 60.0:
            return self._pot_server_available
        self._pot_server_checked_at = now
        try:
            with urllib.request.urlopen(f"{POT_SERVER_URL}/ping", timeout=1.5) as resp:
                self._pot_server_available = (resp.status == 200)
        except Exception:
            self._pot_server_available = False
        return self._pot_server_available

    def _current_position(self) -> float:
        if self.player_status == 1 and self.play_started_ts > 0:
            pos = self.start_offset_sec + (time.monotonic() - self.play_started_ts)
            dur = float(self.current_metadata.get("duration") or 0)
            if dur > 0:
                return min(pos, dur)
            return pos
        return self.last_position_sec

    def _pairing_code_worker(self) -> None:
        """웹 UI 표시용 TV 페어링 코드를 5분마다 갱신 (Screen ID/세션 변경 없음)"""
        yt_sess = self.sessions["cl"]
        while self._running:
            try:
                if yt_sess.is_bound:
                    code = yt_sess.fetch_manual_pairing_code()
                    if code:
                        self.pairing_code = code
                        logger.info(f"[YouTube] TV 페어링 코드 갱신: {self.pairing_code}")
                    for _ in range(30):  # 5분 대기
                        if not self._running:
                            break
                        time.sleep(10)
                else:
                    time.sleep(3)
            except Exception as e:
                logger.debug(f"TV 페어링 코드 갱신 오류: {e}")
                time.sleep(30)

    def _terminate_ffmpeg_locked(self) -> None:
        for attr in ("_ffmpeg_proc", "_ytdlp_proc"):
            proc = getattr(self, attr, None)
            setattr(self, attr, None)
            if proc and proc.poll() is None:
                try:
                    proc.terminate()
                    proc.wait(timeout=2)
                except Exception:
                    try:
                        proc.kill()
                    except Exception:
                        pass

    def stop_playback(self, notify_lounge: bool = True, as_pause: bool = False) -> None:
        with self._lock:
            self._play_generation += 1
            if as_pause:
                self.last_position_sec = self._current_position()
                self.player_status = 2
            else:
                self.last_position_sec = 0.0
                self.start_offset_sec = 0.0
                self.player_status = 4 if self.current_video_id else -1
            self._terminate_ffmpeg_locked()
            self.current_metadata["is_playing"] = False
            self._notify_state()
            if notify_lounge and self.active_session:
                self._send_player_state(self.active_session)

    def _notify_state(self) -> None:
        if self.on_playback_state_change:
            try:
                self.on_playback_state_change(dict(self.current_metadata))
            except Exception as e:
                logger.debug(f"상태 콜백 오류: {e}")

    # --- SSDP DIAL M-SEARCH 리스너 + 주기적 NOTIFY(ssdp:alive) 광고 ---
    def _build_ssdp_notify(self, nt: str, usn: str, nts: str = "ssdp:alive") -> bytes:
        return (
            "NOTIFY * HTTP/1.1\r\n"
            f"HOST: {SSDP_ADDR}:{SSDP_PORT}\r\n"
            "CACHE-CONTROL: max-age=1800\r\n"
            f"LOCATION: http://{self.host_ip}:{self.http_port}/ssdp/device-desc.xml\r\n"
            f"NT: {nt}\r\n"
            f"NTS: {nts}\r\n"
            f"SERVER: Linux/UPnP/1.0 {BRAND}/2.2\r\n"
            f"USN: {usn}\r\n"
            "BOOTID.UPNP.ORG: 1\r\n"
            "CONFIGID.UPNP.ORG: 1\r\n"
            "\r\n"
        ).encode("utf-8")

    def _ssdp_listener_worker(self) -> None:
        logger.info(f"DIAL SSDP 멀티캐스트 리스너 + NOTIFY 광고 구동 중... (IF: {self.host_ip})")
        sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM, socket.IPPROTO_UDP)
        sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        if hasattr(socket, "SO_REUSEPORT"):
            try:
                sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEPORT, 1)
            except Exception:
                pass

        try:
            sock.bind(("", SSDP_PORT))
            try:
                mreq = socket.inet_aton(SSDP_ADDR) + socket.inet_aton(self.host_ip)
                sock.setsockopt(socket.IPPROTO_IP, socket.IP_ADD_MEMBERSHIP, mreq)
            except Exception:
                mreq = socket.inet_aton(SSDP_ADDR) + socket.inet_aton("0.0.0.0")
                sock.setsockopt(socket.IPPROTO_IP, socket.IP_ADD_MEMBERSHIP, mreq)

            # 멀티캐스트 NOTIFY 송출 인터페이스 및 TTL=4 설정 (서브넷/VLAN 릴레이 호환)
            try:
                sock.setsockopt(socket.IPPROTO_IP, socket.IP_MULTICAST_IF, socket.inet_aton(self.host_ip))
            except Exception:
                pass
            try:
                sock.setsockopt(socket.IPPROTO_IP, socket.IP_MULTICAST_TTL, 4)
            except Exception:
                pass
        except Exception as e:
            logger.error(f"SSDP 멀티캐스트 소켓 바인딩 실패: {e}")
            return

        sock.settimeout(2.0)

        dial_st = "urn:dial-multiscreen-org:service:dial:1"
        dial_usn = f"uuid:{self.device_uuid}::{dial_st}"
        root_usn = f"uuid:{self.device_uuid}::upnp:rootdevice"
        uuid_nt = f"uuid:{self.device_uuid}"

        def _make_response(st_val: str, usn_val: str) -> bytes:
            return (
                "HTTP/1.1 200 OK\r\n"
                "CACHE-CONTROL: max-age=1800\r\n"
                "EXT:\r\n"
                f"LOCATION: http://{self.host_ip}:{self.http_port}/ssdp/device-desc.xml\r\n"
                f"SERVER: Linux/UPnP/1.0 {BRAND}/2.2\r\n"
                f"ST: {st_val}\r\n"
                f"USN: {usn_val}\r\n"
                "BOOTID.UPNP.ORG: 1\r\n"
                "CONFIGID.UPNP.ORG: 1\r\n"
                "\r\n"
            ).encode("utf-8")

        resp_dial = _make_response(dial_st, dial_usn)
        resp_root = _make_response("upnp:rootdevice", root_usn)
        resp_uuid = _make_response(uuid_nt, uuid_nt)

        notify_packets = [
            self._build_ssdp_notify(dial_st, dial_usn, "ssdp:alive"),
            self._build_ssdp_notify("upnp:rootdevice", root_usn, "ssdp:alive"),
            self._build_ssdp_notify(uuid_nt, uuid_nt, "ssdp:alive"),
        ]

        def _broadcast_alive() -> None:
            for pkt in notify_packets:
                try:
                    sock.sendto(pkt, (SSDP_ADDR, SSDP_PORT))
                except Exception as ne:
                    logger.debug(f"SSDP NOTIFY 전송 예외: {ne}")

        # 기동 직후 즉시 광고 2회 송출 (LAN -> GUEST 멀티캐스트 릴레이 즉시 반영)
        _broadcast_alive()
        last_notify = time.monotonic() - 18.0  # 2초 뒤 1회 더 보낸 후 20초 주기 유지
        logger.info("DIAL SSDP NOTIFY(ssdp:alive) 주기 광고 활성화 (20초 간격, TTL=4)")

        ssdp_seen: Dict[str, float] = {}
        while self._running:
            now_ts = time.monotonic()
            if now_ts - last_notify >= 20.0:
                _broadcast_alive()
                last_notify = now_ts

            try:
                data, addr = sock.recvfrom(2048)
                msg = data.decode("utf-8", errors="ignore")
                msg_low = msg.lower()
                if "m-search" in msg_low:
                    replied = False
                    if "urn:dial-multiscreen-org:service:dial:1" in msg_low or "ssdp:all" in msg_low:
                        sock.sendto(resp_dial, addr)
                        replied = True
                    if "upnp:rootdevice" in msg_low or "ssdp:all" in msg_low:
                        sock.sendto(resp_root, addr)
                        replied = True
                    if uuid_nt.lower() in msg_low:
                        sock.sendto(resp_uuid, addr)
                        replied = True

                    if replied:
                        throttle = 15.0 if not addr[0].startswith("192.168.1.") else 60.0
                        if now_ts - ssdp_seen.get(addr[0], 0.0) > throttle:
                            ssdp_seen[addr[0]] = now_ts
                            logger.info(f"DIAL SSDP M-SEARCH 응답 전송 -> {addr[0]}:{addr[1]}")
            except socket.timeout:
                continue
            except Exception as e:
                logger.debug(f"SSDP 루프 예외: {e}")
                time.sleep(1)

        sock.close()

    # --- DIAL XML 응답 문서 생성기 (peer-dial / yt-cast-receiver 표준 준수) ---
    def get_device_description_xml(self) -> str:
        return f"""<?xml version="1.0" encoding="utf-8"?>
<root xmlns="urn:schemas-upnp-org:device-1-0">
  <specVersion>
    <major>1</major>
    <minor>0</minor>
  </specVersion>
  <URLBase>http://{self.host_ip}:{self.http_port}</URLBase>
  <device>
    <deviceType>urn:dial-multiscreen-org:device:dial:1</deviceType>
    <friendlyName>{self.speaker_name}</friendlyName>
    <manufacturer>{BRAND}</manufacturer>
    <modelName>{MODEL}</modelName>
    <UDN>uuid:{self.device_uuid}</UDN>
    <serviceList>
      <service>
        <serviceType>urn:dial-multiscreen-org:service:dial:1</serviceType>
        <serviceId>urn:dial-multiscreen-org:serviceId:dial</serviceId>
        <controlURL>/ssdp/notfound</controlURL>
        <eventSubURL>/ssdp/notfound</eventSubURL>
        <SCPDURL>/ssdp/notfound</SCPDURL>
      </service>
    </serviceList>
  </device>
</root>"""

    def get_app_status_xml(self, app_name: str = "YouTube") -> str:
        """표준 peer-dial 형식: additionalData를 생략해 스마트폰이 POST(pairingCode+theme)로 진입하도록 유도"""
        return f"""<?xml version="1.0" encoding="UTF-8"?>
<service xmlns="urn:dial-multiscreen-org:schemas:dial" dialVer="1.7">
  <name>{app_name}</name>
  <options allowStop="false"/>
  <state>running</state>
  <link rel="run" href="{self.app_pid}" />
</service>"""

    def handle_dial_launch(
        self,
        pairing_code: Optional[str] = None,
        theme: str = "cl",
        video_id: Optional[str] = None,
    ) -> str:
        """스마트폰 YouTube(theme='cl') / YouTube Music(theme='m') DIAL POST 요청 처리 (동기 등록으로 레이스 방지)"""
        norm_theme = "m" if theme == "m" else "cl"
        target_session = self.sessions[norm_theme]
        self._switch_active_session(target_session)

        if pairing_code:
            # 세션 초기화 직후라면 최대 3초 대기
            deadline = time.monotonic() + 3.0
            while not target_session.screen_id and time.monotonic() < deadline:
                time.sleep(0.1)
            target_session.register_pairing_code(pairing_code)

        if video_id:
            self.play_youtube_url_or_id(video_id)

        return self.app_pid

    def _switch_active_session(self, target_session: LoungeSession) -> None:
        with self._lock:
            if self.active_session is target_session:
                return
            old_session = self.active_session
            if old_session is not None:
                logger.info(f"활성 세션 전환: {old_session.client_name} -> {target_session.client_name}")
                self.stop_playback(notify_lounge=False)
                old_session.connected_senders = []
                threading.Thread(
                    target=old_session.send_message,
                    args=("loungeScreenDisconnected", {}),
                    daemon=True,
                ).start()
            self.active_session = target_session
            self.current_metadata["client"] = target_session.client_name

    # --- Lounge 응답 메시지 전송 헬퍼 ---
    def _send_now_playing(self, session: LoungeSession, aid: Optional[int] = None) -> None:
        payload: Dict[str, Any] = {}
        if session is self.active_session and self.current_video_id and self.player_status in (1, 2, 3):
            dur = float(self.current_metadata.get("duration") or 0)
            pos = round(self._current_position(), 2)
            payload = {
                "currentTime": str(pos),
                "duration": str(dur),
                "cpn": self.current_cpn,
                "loadedTime": str(dur if self.player_status in (1, 2, 3) else 0),
                "videoId": self.current_video_id,
                "state": str(self.player_status),
                "seekableStartTime": "0",
                "seekableEndTime": str(dur),
            }
            if self.playlist_id:
                payload["listId"] = self.playlist_id
            if self.playlist_ids:
                payload["currentIndex"] = str(self.playlist_index)
            if self.ctt:
                payload["ctt"] = self.ctt
        session.send_message("nowPlaying", payload, aid=aid)

    def _send_player_state(self, session: LoungeSession, aid: Optional[int] = None) -> None:
        dur = float(self.current_metadata.get("duration") or 0)
        pos = round(self._current_position(), 2)
        payload = {
            "state": str(self.player_status),
            "currentTime": str(pos),
            "duration": str(dur),
            "loadedTime": str(dur if self.player_status in (1, 2, 3) else 0),
            "seekableStartTime": "0",
            "seekableEndTime": str(dur),
            "cpn": self.current_cpn,
        }
        session.send_message("onStateChange", payload, aid=aid)

    def _send_volume(self, session: LoungeSession, aid: Optional[int] = None) -> None:
        session.send_message("onVolumeChanged", {
            "volume": str(self.current_volume),
            "muted": "true" if self.is_muted else "false",
        }, aid=aid)

    def _send_nav_info(self, session: LoungeSession, aid: Optional[int] = None) -> None:
        has_prev = self.playlist_index > 0
        has_next = self.playlist_index + 1 < len(self.playlist_ids)
        session.send_message("onHasPreviousNextChanged", {
            "hasPrevious": "true" if has_prev else "false",
            "hasNext": "true" if has_next else "false",
        }, aid=aid)

    # --- Lounge 수신 명령 라우터 ---
    def _handle_lounge_message(self, session: LoungeSession, aid: int, name: str, payload: Any) -> None:
        p = payload if isinstance(payload, dict) else {}

        if name == "loungeStatus":
            raw_devices = p.get("devices", "[]")
            try:
                devices = json.loads(raw_devices) if isinstance(raw_devices, str) else raw_devices
            except Exception:
                devices = []
            remotes = [d for d in devices if isinstance(d, dict) and d.get("type") == "REMOTE_CONTROL"]
            prev_count = len(session.connected_senders)
            session.connected_senders = remotes

            if remotes:
                if self.active_session is None or prev_count == 0:
                    self._switch_active_session(session)
                if prev_count == 0:
                    logger.info(f"[{session.client_name}] 리모트 기기 연결됨 ({len(remotes)}대)")
                    self._send_volume(session, aid=aid)
                    self._send_now_playing(session, aid=aid)
                    session.send_message("onAutoplayModeChanged", {"autoplayMode": "UNSUPPORTED"}, aid=aid)
                    self._send_nav_info(session, aid=aid)
            elif prev_count > 0 and session is self.active_session:
                logger.info(f"[{session.client_name}] 모든 스마트폰 캐스트 연결 해제 감지 -> 재생 중지")
                self.stop_playback(notify_lounge=False)
            return

        if name == "getNowPlaying":
            self._send_now_playing(session, aid=aid)
            return

        if name == "getDiscoveryDeviceId":
            session.send_message("onDiscoveryDeviceId", {"deviceId": self.device_uuid}, aid=aid)
            return

        if name == "getVolume":
            self._send_volume(session, aid=aid)
            return

        if name == "setVolume":
            vol_raw = p.get("volume")
            muted_raw = p.get("muted")
            if vol_raw is not None:
                try:
                    self.current_volume = max(0, min(100, int(float(vol_raw))))
                    if self.on_volume_change:
                        self.on_volume_change(self.current_volume)
                except Exception:
                    pass
            if muted_raw is not None:
                self.is_muted = str(muted_raw).lower() == "true"
            self._send_volume(session, aid=aid)
            return

        if name == "setPlaylist":
            self._switch_active_session(session)
            vid = p.get("videoId", "")
            raw_ids = p.get("videoIds", "")
            ids = [x.strip() for x in raw_ids.split(",") if x.strip()] if isinstance(raw_ids, str) and raw_ids else []
            try:
                cur_idx = int(p.get("currentIndex", 0))
            except Exception:
                cur_idx = 0
            try:
                cur_time = float(p.get("currentTime", 0) or 0)
            except Exception:
                cur_time = 0.0

            if not vid and ids:
                cur_idx = max(0, min(cur_idx, len(ids) - 1))
                vid = ids[cur_idx]
            elif vid and not ids:
                ids = [vid]
                cur_idx = 0
            elif vid and ids:
                if 0 <= cur_idx < len(ids) and ids[cur_idx] == vid:
                    pass
                elif vid in ids:
                    cur_idx = ids.index(vid)

            with self._lock:
                self.playlist_ids = ids
                self.playlist_index = cur_idx
                self.playlist_id = str(p.get("listId", "") or "")
                self.ctt = str(p.get("ctt", "") or "")

            if vid:
                logger.info(
                    f"[{session.client_name}] setPlaylist 수신 -> videoId={vid} "
                    f"(큐 {cur_idx + 1}/{len(ids)}, start={cur_time:.1f}s)"
                )
                self._send_nav_info(session, aid=aid)
                self.play_youtube_url_or_id(vid, start_sec=cur_time)
            return

        if name in ("addVideo", "insertVideo"):
            self._switch_active_session(session)
            vid = p.get("videoId", "")
            if vid:
                with self._lock:
                    if name == "insertVideo" and self.playlist_ids:
                        self.playlist_ids.insert(self.playlist_index + 1, vid)
                    else:
                        self.playlist_ids.append(vid)
                    should_start = not self.current_metadata.get("is_playing") and not self.current_video_id
                self._send_nav_info(session, aid=aid)
                if should_start:
                    self.play_youtube_url_or_id(vid)
            return

        if name == "removeVideo":
            vid = p.get("videoId", "")
            with self._lock:
                if vid in self.playlist_ids:
                    idx = self.playlist_ids.index(vid)
                    self.playlist_ids.pop(idx)
                    if idx < self.playlist_index:
                        self.playlist_index = max(0, self.playlist_index - 1)
            self._send_nav_info(session, aid=aid)
            return

        if name == "next":
            self._play_adjacent(1, session, aid)
            return

        if name == "previous":
            self._play_adjacent(-1, session, aid)
            return

        if name == "pause":
            logger.info(f"[{session.client_name}] 일시정지(pause) 수신")
            self.stop_playback(notify_lounge=True, as_pause=True)
            return

        if name == "stopVideo":
            logger.info(f"[{session.client_name}] 정지(stopVideo) 수신")
            self.stop_playback(notify_lounge=True, as_pause=False)
            return

        if name == "play":
            if self.current_video_id and self.player_status != 1:
                resume_pos = self.last_position_sec
                logger.info(f"[{session.client_name}] 재생 재개(play) 수신 (pos={resume_pos:.1f}s)")
                self.play_youtube_url_or_id(self.current_video_id, start_sec=resume_pos)
            return

        if name == "seekTo":
            try:
                new_time = max(0.0, float(p.get("newTime", 0) or 0))
            except Exception:
                new_time = 0.0
            if self.current_video_id:
                logger.info(f"[{session.client_name}] 탐색(seekTo) 수신 -> {new_time:.1f}s")
                self.play_youtube_url_or_id(self.current_video_id, start_sec=new_time)
            return

        if name in ("remoteDisconnected", "onRemoteDisconnected"):
            if session is self.active_session and self.current_metadata.get("is_playing"):
                logger.info(f"[{session.client_name}] 리모트 연결 해제 이벤트 -> 재생 중지")
                self.stop_playback(notify_lounge=False)
            return

        # 알 수 없는 명령에 videoId가 포함된 경우 fallback
        if isinstance(p, dict) and p.get("videoId"):
            vid = str(p["videoId"])
            if re.match(r"^[a-zA-Z0-9_-]{11}$", vid):
                self._switch_active_session(session)
                logger.info(f"[{session.client_name}] 기타 명령({name})에서 videoId={vid} 감지 -> 재생")
                self.play_youtube_url_or_id(vid)

    def _play_adjacent(self, delta: int, session: LoungeSession, aid: Optional[int] = None) -> None:
        with self._lock:
            new_idx = self.playlist_index + delta
            if 0 <= new_idx < len(self.playlist_ids):
                self.playlist_index = new_idx
                next_vid = self.playlist_ids[new_idx]
            else:
                next_vid = None
        if next_vid:
            logger.info(f"[{session.client_name}] 트랙 이동({delta:+d}) -> {next_vid} ({self.playlist_index + 1}/{len(self.playlist_ids)})")
            self._send_nav_info(session, aid=aid)
            self.play_youtube_url_or_id(next_vid)

    # --- yt-dlp & ffmpeg 오디오 스트림 추출 및 재생 ---
    def play_youtube_url_or_id(self, query: str, start_sec: float = 0.0) -> bool:
        logger.info(f"유튜브 오디오 재생 요청 수신: {query} (start={start_sec:.1f}s)")
        with self._lock:
            self._play_generation += 1
            gen = self._play_generation
            self.player_status = 3  # LOADING
            if re.match(r"^[a-zA-Z0-9_-]{11}$", query.strip()):
                self.current_video_id = query.strip()
            self.current_cpn = uuid.uuid4().hex[:16]
            if self.active_session:
                self._send_player_state(self.active_session)
        threading.Thread(
            target=self._play_worker,
            args=(query, start_sec, gen),
            daemon=True,
        ).start()
        return True

    def _play_worker(self, query: str, start_sec: float, gen: int) -> None:
        target_url = query.strip()
        if re.match(r"^[a-zA-Z0-9_-]{11}$", target_url):
            target_url = f"https://www.youtube.com/watch?v={target_url}"
        elif not target_url.startswith("http"):
            target_url = f"ytsearch1:{target_url}"

        try:
            import yt_dlp

            use_pot = self._check_pot_server()
            extractor_args: Dict[str, Any] = {
                "youtube": {
                    "player_client": ["mweb", "tv", "web_safari"] if use_pot else ["android_vr", "tv", "web"],
                }
            }
            if use_pot:
                extractor_args["youtubepot-bgutilhttp"] = {
                    "base_url": [POT_SERVER_URL],
                }
                logger.info(f"yt-dlp PO Token 서버 연동 활성화 ({POT_SERVER_URL}, client=mweb/tv/web_safari)")

            ydl_opts: Dict[str, Any] = {
                "format": "bestaudio[ext=m4a]/bestaudio/best",
                "noplaylist": True,
                "quiet": True,
                "no_warnings": True,
                "default_search": "ytsearch1",
                "extractor_args": extractor_args,
            }

            with yt_dlp.YoutubeDL(ydl_opts) as ydl:
                info = ydl.extract_info(target_url, download=False)
                if "entries" in info and info["entries"]:
                    info = info["entries"][0]

                stream_url = info.get("url")
                http_headers = info.get("http_headers") or {}
                title = info.get("title", "알 수 없는 곡")
                author = info.get("uploader") or info.get("artist") or "YouTube"
                thumbnail = info.get("thumbnail", "")
                duration = info.get("duration") or 0
                video_id = info.get("id", "")
                canonical_url = info.get("webpage_url") or (f"https://www.youtube.com/watch?v={video_id}" if video_id else target_url)

                if not stream_url:
                    logger.error("오디오 스트림 URL 추출 실패")
                    return

            # 추출하는 사이 새 곡 요청이 들어왔으면 중단
            with self._lock:
                if gen != self._play_generation or not self._running:
                    logger.info(f"이전 재생 요청 취소됨 (gen={gen} != {self._play_generation})")
                    return

                self._terminate_ffmpeg_locked()
                self.current_video_id = video_id
                self.current_stream_url = stream_url
                self.start_offset_sec = max(0.0, start_sec)
                self.last_position_sec = self.start_offset_sec
                self.play_started_ts = time.monotonic()
                self.player_status = 1  # PLAYING
                client_label = self.active_session.client_name if self.active_session else "YouTube"
                self.current_metadata = {
                    "title": title,
                    "author": author,
                    "thumbnail": thumbnail,
                    "duration": duration,
                    "is_playing": True,
                    "video_id": video_id,
                    "client": client_label,
                }
                self._notify_state()

                logger.info(
                    f"[{client_label}] 오디오 추출 성공: [{title}] by [{author}] "
                    f"(ID={video_id}, dur={duration}s, has_pot={'pot=' in stream_url})"
                )

                if self.active_session:
                    self._send_now_playing(self.active_session)
                    self._send_player_state(self.active_session)

            def _run_ffmpeg_direct() -> tuple[int, int, List[str]]:
                cmd = [
                    "ffmpeg",
                    "-hide_banner",
                    "-loglevel", "warning",
                    "-re",
                    "-reconnect", "1",
                    "-reconnect_streamed", "1",
                    "-reconnect_delay_max", "5",
                ]
                header_lines = []
                for hk, hv in http_headers.items():
                    if hk.lower() == "user-agent":
                        cmd.extend(["-user_agent", str(hv)])
                    else:
                        header_lines.append(f"{hk}: {hv}")
                if header_lines:
                    cmd.extend(["-headers", "\r\n".join(header_lines) + "\r\n"])
                if self.start_offset_sec > 0.5:
                    cmd.extend(["-ss", f"{self.start_offset_sec:.2f}"])
                cmd.extend([
                    "-i", stream_url,
                    "-vn",
                    "-f", "s16le",
                    "-acodec", "pcm_s16le",
                    "-ar", "44100",
                    "-ac", "2",
                    "pipe:1",
                ])
                with self._lock:
                    if gen != self._play_generation or not self._running:
                        return 0, 0, []
                    proc = subprocess.Popen(cmd, stdout=subprocess.PIPE, stderr=subprocess.PIPE, bufsize=65536)
                    self._ffmpeg_proc = proc

                stderr_lines: List[str] = []

                def _drain():
                    if not proc.stderr:
                        return
                    for raw in proc.stderr:
                        txt = raw.decode("utf-8", errors="ignore").strip()
                        if txt:
                            stderr_lines.append(txt)
                            if len(stderr_lines) > 15:
                                stderr_lines.pop(0)

                eth = threading.Thread(target=_drain, daemon=True)
                eth.start()
                chunks_sent = 0
                if proc.stdout:
                    while self._running and gen == self._play_generation:
                        chunk = proc.stdout.read(8192)
                        if not chunk:
                            break
                        chunks_sent += 1
                        if self.on_audio_chunk:
                            self.on_audio_chunk(chunk)
                proc.wait()
                eth.join(timeout=1.0)
                return proc.returncode, chunks_sent, stderr_lines

            def _run_ytdlp_pipe() -> tuple[int, int, List[str]]:
                yt_cmd = [
                    "yt-dlp",
                    "--no-playlist",
                    "--quiet",
                    "--no-warnings",
                    "-f", "bestaudio[ext=m4a]/bestaudio/best",
                    "-o", "-",
                ]
                if use_pot:
                    yt_cmd.extend(["--extractor-args", "youtube:player_client=mweb,tv,web_safari"])
                    yt_cmd.extend(["--extractor-args", f"youtubepot-bgutilhttp:base_url={POT_SERVER_URL}"])
                else:
                    yt_cmd.extend(["--extractor-args", "youtube:player_client=android_vr,tv,web"])
                yt_cmd.append(canonical_url)

                ff_cmd = [
                    "ffmpeg",
                    "-hide_banner",
                    "-loglevel", "warning",
                    "-re",
                    "-i", "pipe:0",
                    "-vn",
                    "-f", "s16le",
                    "-acodec", "pcm_s16le",
                    "-ar", "44100",
                    "-ac", "2",
                    "pipe:1",
                ]
                with self._lock:
                    if gen != self._play_generation or not self._running:
                        return 0, 0, []
                    yproc = subprocess.Popen(yt_cmd, stdout=subprocess.PIPE, stderr=subprocess.PIPE, bufsize=65536)
                    fproc = subprocess.Popen(ff_cmd, stdin=yproc.stdout, stdout=subprocess.PIPE, stderr=subprocess.PIPE, bufsize=65536)
                    if yproc.stdout:
                        yproc.stdout.close()
                    self._ytdlp_proc = yproc
                    self._ffmpeg_proc = fproc

                stderr_lines: List[str] = []

                def _drain(stream, prefix):
                    if not stream:
                        return
                    for raw in stream:
                        txt = raw.decode("utf-8", errors="ignore").strip()
                        if txt:
                            stderr_lines.append(f"{prefix}{txt}")
                            if len(stderr_lines) > 15:
                                stderr_lines.pop(0)

                t1 = threading.Thread(target=_drain, args=(yproc.stderr, "[yt-dlp] "), daemon=True)
                t2 = threading.Thread(target=_drain, args=(fproc.stderr, "[ffmpeg] "), daemon=True)
                t1.start()
                t2.start()
                chunks_sent = 0
                if fproc.stdout:
                    while self._running and gen == self._play_generation:
                        chunk = fproc.stdout.read(8192)
                        if not chunk:
                            break
                        chunks_sent += 1
                        if self.on_audio_chunk:
                            self.on_audio_chunk(chunk)
                fproc.wait()
                if yproc.poll() is None:
                    try:
                        yproc.terminate()
                        yproc.wait(timeout=2)
                    except Exception:
                        yproc.kill()
                t1.join(timeout=1.0)
                t2.join(timeout=1.0)
                return fproc.returncode, chunks_sent, stderr_lines

            # 1차: 직통 ffmpeg(시크 지원 + 모든 헤더 전달), 0바이트 실패(403 등) 시 yt-dlp 파이프로 즉시 폴백
            rc, chunks_sent, stderr_lines = _run_ffmpeg_direct()
            if chunks_sent == 0 and rc != 0 and gen == self._play_generation and self._running:
                logger.warning(f"ffmpeg 직접 스트리밍 실패(code={rc}: {' | '.join(stderr_lines[-3:])}) -> yt-dlp 파이프 모드로 자동 전환")
                rc, chunks_sent, stderr_lines = _run_ytdlp_pipe()

            natural_end = False
            next_vid: Optional[str] = None
            with self._lock:
                if gen == self._play_generation:
                    self._ffmpeg_proc = None
                    self._ytdlp_proc = None
                    if rc != 0 and stderr_lines:
                        logger.error(f"오디오 디코딩 비정상 종료 (code={rc}, chunks={chunks_sent}): {' | '.join(stderr_lines[-5:])}")
                    else:
                        logger.info(f"유튜브 오디오 스트림 재생 완료 (Exit code: {rc}, chunks={chunks_sent})")

                    if rc == 0 and chunks_sent > 0 and self.playlist_index + 1 < len(self.playlist_ids):
                        self.playlist_index += 1
                        next_vid = self.playlist_ids[self.playlist_index]
                    else:
                        natural_end = True
                        self.player_status = 0  # ENDED
                        self.current_metadata["is_playing"] = False
                        self._notify_state()

            if next_vid:
                logger.info(f"플레이리스트 다음 곡 자동 재생: {next_vid} ({self.playlist_index + 1}/{len(self.playlist_ids)})")
                if self.active_session:
                    self._send_nav_info(self.active_session)
                self.play_youtube_url_or_id(next_vid)
            elif natural_end and self.active_session:
                self._send_player_state(self.active_session)

        except Exception as e:
            logger.error(f"유튜브 오디오 재생 처리 실패: {e}")
            with self._lock:
                if gen == self._play_generation:
                    self.player_status = -1
                    self.current_metadata["is_playing"] = False
                    self._notify_state()
                    if self.active_session:
                        self._send_player_state(self.active_session)

    def get_status_dict(self) -> Dict[str, Any]:
        return {
            "pairing_code": self.pairing_code,
            "metadata": self.current_metadata,
            "is_playing": self.current_metadata.get("is_playing", False),
            "active_client": self.active_session.client_name if self.active_session else None,
            "pot_server_available": self._pot_server_available,
            "sessions": {
                k: {
                    "client": s.client_name,
                    "bound": s.is_bound,
                    "screen_id": s.screen_id,
                    "senders": len(s.connected_senders),
                }
                for k, s in self.sessions.items()
            },
        }
