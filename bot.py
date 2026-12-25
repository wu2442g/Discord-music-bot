from bootstrap import ensure_packages

if __name__ == "__main__":
    ensure_packages()       # 必須在匯入其他套件之前

import asyncio
import gc
import json
import os
import queue
import random
import sys
import threading
import traceback
import time
import uuid
from ctypes.util import find_library
from dataclasses import dataclass, field, replace
from importlib.util import find_spec
from pathlib import Path
from types import MethodType, SimpleNamespace
from typing import Optional, List
from dotenv import dotenv_values, load_dotenv
import audioop
import discord
from discord import app_commands, Interaction, ButtonStyle
from discord.ext import commands
from discord.ui import View, Button
from media_worker import (
    FRAMES_FOOTER, FRAMES_MAGIC, INDEX_ENTRY, INDEX_STEP, MediaWorkerPool, WorkerThrottle, find_ffmpeg,
)
from web_panel import WebPanel

# ==================== 設定區 ====================
ENV_FILE = Path(__file__).resolve().with_name(".env")
load_dotenv(dotenv_path=ENV_FILE)
TOKEN = (
    os.getenv("DISCORD_TOKEN", "").strip()
    or (dotenv_values(ENV_FILE).get("DISCORD_TOKEN") or "").strip()
)
CACHE_DIR = Path(os.getenv("MUSIC_CACHE_DIR", "./cache")).expanduser()
MUSIC_AUDIO_MODE = os.getenv("MUSIC_AUDIO_MODE", "opus").strip().lower()
STATE_FILE = Path(__file__).resolve().parent / "music_bot_state.json"
MAX_DURATION = 90000 * 60
MAX_QUEUE_SIZE = 100
MAX_PLAYLIST_SIZE = 60          # 一次最多匯入幾首
EMPTY_VOICE_TIMEOUT = 24 * 60 * 60
AUDIO_BUFFER_FRAMES = 150       # 預存 3 秒，硬碟暫時變慢也不會中斷
AUDIO_BUFFER_PRIME_FRAMES = 25
AUDIO_BUFFER_PRIME_TIMEOUT = 2.0
SONG_TRANSITION_PRELOAD_SECONDS = 0.5
FRAMES_PER_SECOND = 50          # Discord 每個封包 20 ms
SEEK_STEP_SECONDS = 10
DIRECT_URL_SECONDS = 1800       # 下載網址有時效，超過就重新查詢
MAX_HISTORY = 20                # 「上一首」最多記住幾首
PANEL_UPDATE_INTERVAL = 5.0     # Discord 面板最短更新間隔，避免觸發速率限制（429）
ENCRYPTION_CHECK_DELAY = 5.0
STALL_SECONDS = 0.06            # 封包晚這麼多就算一次卡頓
CATCH_UP_LIMIT = 0.1            # 晚超過這麼多就順延，不一口氣補送
STALL_REPORT_INTERVAL = 30.0
MUSIC_CHANNEL_TOPIC = "在此頻道直接傳連結或關鍵字即可點播音樂"
ALREADY_ACKNOWLEDGED = 40060    # Discord 錯誤碼：互動已被另一個程式回覆
OLD_MESSAGE_EDIT_LIMIT = 30046  # Discord 錯誤碼：超過 1 小時的訊息編輯太多次
PANEL_UPDATE_DELAY = 0.4        # 稍等一下，把同一個動作引起的多次變更合成一次
# ===============================================

if MUSIC_AUDIO_MODE not in {"pcm", "opus"}:
    raise ValueError("MUSIC_AUDIO_MODE must be either 'pcm' or 'opus'")

CACHE_DIR.mkdir(parents=True, exist_ok=True)

# 啟動時清空上次異常結束留下的暫存
for cache_file in CACHE_DIR.iterdir():
    if cache_file.is_file():
        try:
            cache_file.unlink()
        except OSError as error:
            print(f"Could not remove stale cache file {cache_file}: {error}")


@dataclass(eq=False)
class Song:
    title: str
    url: str
    duration: int
    requester: discord.Member
    file_path: Optional[Path] = None
    download_task: Optional[asyncio.Task] = None
    progress: float = 0.0          # 0~100
    discarded: bool = False
    thumbnail: str = ""
    artist: str = ""
    track: str = ""
    channel: str = ""               # 以下三項只用來顯示在網頁
    views: int = 0
    released: str = ""              # YYYYMMDD
    direct: Optional[dict] = None   # 查歌時拿到的下載網址，過期後不使用
    found_at: float = field(default_factory=time.monotonic)
    song_id: str = field(default_factory=lambda: uuid.uuid4().hex)


class PrefetchedAudioSource(discord.AudioSource):
    def __init__(self, source: discord.AudioSource, first_frame: bytes):
        self.source = source
        # 每筆是 (世代, 封包)；快轉時世代加一，舊世代的封包一律丟棄
        self._frames: queue.Queue[tuple[int, bytes]] = queue.Queue(maxsize=AUDIO_BUFFER_FRAMES)
        self._frames.put_nowait((0, first_frame))
        self._seek_lock = threading.Lock()
        self._seek_target: Optional[int] = None
        self._generation = 0
        self._wake = threading.Event()
        self.position = 0           # 已送出的封包數
        self._stop = threading.Event()
        self._finished = threading.Event()
        self._primed = threading.Event()
        self._current_error: Optional[Exception] = None
        self.buffer_wait_count = 0
        self.buffer_wait_over_10ms_count = 0
        self.buffer_wait_total_seconds = 0.0
        self.buffer_wait_max_seconds = 0.0
        self.read_gap_over_22ms_count = 0
        self.read_gap_over_30ms_count = 0
        self.read_gap_max_seconds = 0.0
        self._last_read_at: Optional[float] = None
        self._reader_thread = threading.Thread(
            target=self._read_ahead,
            name="audio-source-reader",
            daemon=True,
        )
        self._reader_thread.start()

    def _read_ahead(self):
        generation = 0
        try:
            while not self._stop.is_set():
                with self._seek_lock:
                    target = self._seek_target
                    self._seek_target = None
                    self._wake.clear()
                    generation = self._generation
                if target is not None:
                    self.source.seek(target)
                frame = self.source.read()

                # 空封包代表播完，也要排進佇列
                while not self._stop.is_set() and generation == self._generation:
                    try:
                        self._frames.put((generation, frame), timeout=0.1)
                        break
                    except queue.Full:
                        continue

                if not frame:
                    self._primed.set()
                    # 播完後仍可能往回快轉，等到有動作為止
                    if not self._stop.is_set():
                        self._wake.wait()
                elif self._frames.qsize() >= AUDIO_BUFFER_PRIME_FRAMES:
                    self._primed.set()
        except Exception as error:
            if not self._stop.is_set():
                self._current_error = error
        finally:
            self._finished.set()
            self._primed.set()

    def wait_until_primed(self) -> bool:
        self._primed.wait(AUDIO_BUFFER_PRIME_TIMEOUT)
        return self._frames.qsize() >= AUDIO_BUFFER_PRIME_FRAMES or self._finished.is_set()

    def read(self) -> bytes:
        now = time.perf_counter()
        if self._last_read_at is not None:
            read_gap = now - self._last_read_at
            self.read_gap_max_seconds = max(self.read_gap_max_seconds, read_gap)
            if read_gap > 0.022:
                self.read_gap_over_22ms_count += 1
            if read_gap > 0.030:
                self.read_gap_over_30ms_count += 1
        self._last_read_at = now

        while True:
            try:
                generation, frame = self._frames.get_nowait()
            except queue.Empty:
                started = time.perf_counter()
                try:
                    generation, frame = self._frames.get(timeout=0.1)
                except queue.Empty:
                    if self._finished.is_set() and self._current_error is not None:
                        raise self._current_error
                    if self._finished.is_set() or self._stop.is_set():
                        return b""
                    waited = time.perf_counter() - started
                    self._record_buffer_wait(waited)
                    continue
                waited = time.perf_counter() - started
                self._record_buffer_wait(waited)
            with self._seek_lock:
                if generation != self._generation:
                    continue
                if frame:
                    self.position += 1
                return frame

    def seek(self, frame_index: int):
        """立即跳到指定封包。只改變讀取位置，不會中斷播放。"""
        with self._seek_lock:
            while True:
                try:
                    self._frames.get_nowait()
                except queue.Empty:
                    break
            self._generation += 1
            self._seek_target = frame_index
            self.position = frame_index
            self._wake.set()

    def _record_buffer_wait(self, waited: float):
        self.buffer_wait_total_seconds += waited
        self.buffer_wait_max_seconds = max(self.buffer_wait_max_seconds, waited)
        if waited > 0.002:
            self.buffer_wait_count += 1
        if waited > 0.010:
            self.buffer_wait_over_10ms_count += 1

    def is_opus(self) -> bool:
        return self.source.is_opus()

    def cleanup(self):
        self._stop.set()
        self._wake.set()
        self.source.cleanup()
        if self._reader_thread is not threading.current_thread():
            self._reader_thread.join(timeout=1.0)


class CachedOpusAudioSource(discord.AudioSource):
    def __init__(self, file_path: Path):
        self._file = file_path.open("rb")
        try:
            self._file.seek(-FRAMES_FOOTER.size, os.SEEK_END)
            self._index_start, self.total_frames, magic = FRAMES_FOOTER.unpack(
                self._file.read(FRAMES_FOOTER.size)
            )
            if magic != FRAMES_MAGIC:
                raise RuntimeError("Cached Opus file has an invalid footer")
            self._file.seek(0)
        except Exception:
            self._file.close()
            raise
        self._next_frame = 0

    def read(self) -> bytes:
        if self._next_frame >= self.total_frames:
            return b""
        packet_length = self._file.read(4)
        if len(packet_length) != 4:
            raise RuntimeError("Cached Opus packet length is truncated")

        size = int.from_bytes(packet_length, byteorder="big")
        if size == 0:
            raise RuntimeError("Cached Opus packet has an invalid zero length")

        packet = self._file.read(size)
        if len(packet) != size:
            raise RuntimeError("Cached Opus packet data is truncated")
        self._next_frame += 1
        return packet

    def seek(self, frame_index: int):
        self._next_frame = max(0, min(frame_index, self.total_frames))
        if self._next_frame == self.total_frames:
            return
        entry, remaining = divmod(self._next_frame, INDEX_STEP)
        self._file.seek(self._index_start + entry * INDEX_ENTRY.size)
        self._file.seek(INDEX_ENTRY.unpack(self._file.read(INDEX_ENTRY.size))[0])
        for _ in range(remaining):
            size = int.from_bytes(self._file.read(4), byteorder="big")
            self._file.seek(size, os.SEEK_CUR)

    def is_opus(self) -> bool:
        return True

    def cleanup(self):
        self._file.close()


class CachedPCMAudioSource(discord.AudioSource):
    total_frames = None

    def __init__(self, file_path: Path):
        self._path = str(file_path)
        self._lock = threading.Lock()
        self._closed = False
        self._source = self._open(0)

    def _open(self, frame_index: int) -> discord.FFmpegPCMAudio:
        return discord.FFmpegPCMAudio(
            self._path,
            executable=find_ffmpeg() or "ffmpeg",
            before_options=f"-ss {frame_index / FRAMES_PER_SECOND:.3f}" if frame_index else None,
            options="-vn -ar 48000 -ac 2 -af aresample=48000",
        )

    def read(self) -> bytes:
        return self._source.read()

    def seek(self, frame_index: int):
        with self._lock:
            if self._closed:
                return
            self._source.cleanup()
            self._source = self._open(frame_index)

    def cleanup(self):
        with self._lock:
            self._closed = True
            self._source.cleanup()


def load_bundled_opus():
    """Linux 主機沒有安裝 libopus 時，改用 pip 套件 av 內附的。"""
    if discord.opus.is_loaded() or sys.platform != "linux" or find_library("opus"):
        return
    package = find_spec("av")
    if package is None or package.origin is None:
        return
    for library in (Path(package.origin).parents[1] / "av.libs").glob("libopus*.so*"):
        try:
            discord.opus.load_opus(str(library))
            return
        except OSError as error:
            print(f"Could not load {library.name}: {error}")


load_bundled_opus()


class OpusVolumeSource(discord.AudioSource):
    """音量 100% 時原封不動送出 Opus；其他音量才逐封包解碼、調整、再編碼。"""

    def __init__(self, original: PrefetchedAudioSource, volume: float):
        self.original = original
        self.volume = volume
        self._decoder: Optional[discord.opus.Decoder] = None
        self._encoder: Optional[discord.opus.Encoder] = None

    def read(self) -> bytes:
        packet = self.original.read()
        volume = self.volume
        if not packet or volume >= 1.0:
            self._decoder = self._encoder = None
            return packet
        try:
            if self._decoder is None:
                self._decoder = discord.opus.Decoder()
                self._encoder = discord.opus.Encoder(bitrate=192)
            pcm = audioop.mul(self._decoder.decode(packet), 2, volume)
            return self._encoder.encode(pcm, len(pcm) // self._encoder.SAMPLE_SIZE)
        except Exception as error:
            # 音量元件缺少或不相容時維持原音量，不讓歌曲中斷
            print(f"Volume control is unavailable: {error!r}")
            self._decoder = self._encoder = None
            self.volume = 1.0
            return packet

    def is_opus(self) -> bool:
        return True

    def cleanup(self):
        self.original.cleanup()


class GuildMusicPlayer:
    def __init__(self, bot: commands.Bot, guild: discord.Guild):
        self.bot = bot
        self.guild = guild
        self.queue: asyncio.Queue[Song] = asyncio.Queue()
        self.current: Optional[Song] = None
        self.voice_client: Optional[discord.VoiceClient] = None
        self.lock = asyncio.Lock()
        self.playing = False
        self.loop_mode = 0          # 0=關, 1=單曲, 2=清單
        # Opus 直送原本就是 100%；PCM 模式維持原本的 50%
        self.volume = 1.0 if MUSIC_AUDIO_MODE == "opus" else 0.5
        self.control_message: Optional[discord.Message] = None
        self.music_channel_id: Optional[int] = None
        self._download_sem = asyncio.Semaphore(2)  # 預載中仍可立刻下載使用者改點的歌
        self.keep_voice = False
        self._empty_voice_task: Optional[asyncio.Task] = None
        self._play_generation = 0
        self._play_task: Optional[asyncio.Task] = None
        self.history: List[Song] = []
        self._buffered: Optional[PrefetchedAudioSource] = None
        self._action: Optional[str] = None      # 使用者要求的換歌動作：skip / prev
        self._interrupt = asyncio.Event()
        self._track_ended: Optional[asyncio.Event] = None
        self.last_error = ""
        self._encryption_task: Optional[asyncio.Task] = None
        self._stall_count = 0
        self._stall_max = 0.0
        self._stall_reported_at = 0.0
        self._panel_dirty = False
        self._panel_shown: Optional[tuple] = None    # 面板上目前的內容，沒變就不重送
        self._panel_task: Optional[asyncio.Task] = None

    # ---------- 狀態 ----------
    @property
    def status(self) -> str:
        if self.current is None:
            return "idle"
        if self._buffered is not None and self.voice_client:
            if self.voice_client.is_paused():
                return "paused"
            if self.voice_client.is_playing():
                return "playing"
        return "loading"

    @property
    def position(self) -> float:
        return self._buffered.position / FRAMES_PER_SECOND if self._buffered else 0.0

    @property
    def duration(self) -> float:
        if self._buffered is not None and self._buffered.source.total_frames:
            return self._buffered.source.total_frames / FRAMES_PER_SECOND
        return float(self.current.duration or 0) if self.current else 0.0

    # ---------- 佇列 ----------
    def _ensure_playing(self):
        if not self.playing and (not self._play_task or self._play_task.done()):
            self._play_task = asyncio.create_task(self.play_loop())

    def _push_front(self, song: Song):
        self.queue.put_nowait(song)
        self.queue._queue.rotate(1)

    def find_queued(self, song_id: str) -> Optional[Song]:
        return next((s for s in self.queue._queue if s.song_id == song_id), None)

    def _remember(self, song: Song):
        """記到播放紀錄。只有最近一首保留音檔，讓「上一首」能立刻播放。"""
        self.history = [s for s in self.history if s is not song][-(MAX_HISTORY - 1):]
        for old in self.history:
            if old is not self.current and old not in self.queue._queue:
                self._discard_song(old)
        self.history.append(song)

    def _take_previous(self) -> Song:
        song = self.history.pop()
        return self._revive(song)

    def _revive(self, song: Song) -> Song:
        """讓播過的歌能再播一次；音檔已刪除時換成一份新的。"""
        if song in self.queue._queue:       # 清單循環時它也排在佇列後面
            self.queue._queue.remove(song)
        if song.discarded:
            song = replace(
                song, file_path=None, download_task=None, progress=0.0,
                discarded=False, song_id=uuid.uuid4().hex,
            )
        return song

    async def shuffle(self):
        random.shuffle(self.queue._queue)
        self._start_preload()
        await self.update_control_panel()

    async def remove_queued(self, song_id: str) -> bool:
        song = self.find_queued(song_id)
        if song is None:
            return False
        self.queue._queue.remove(song)
        if song not in self.history[-1:]:
            self._discard_song(song)
        self._start_preload()
        await self.update_control_panel()
        return True

    async def play_queued(self, song_id: str) -> bool:
        song = self.find_queued(song_id)
        if song is None:
            return False
        self.queue._queue.remove(song)
        self.queue._queue.appendleft(song)
        await self.skip()
        return True

    async def replay(self, song_id: str, requester) -> bool:
        """立刻重播清單上播過的歌。"""
        song = next((s for s in self.history if s.song_id == song_id), None)
        if song is None:
            return False
        self.history.remove(song)
        song = self._revive(song)
        song.requester = requester
        self._push_front(song)
        if self.current is not None:
            self._switch_song("skip")
        else:
            self._ensure_playing()
        await self.update_control_panel()
        return True

    async def enqueue(self, song: Song) -> bool:
        async with self.lock:
            if self.queue.qsize() >= MAX_QUEUE_SIZE:
                return False
            await self.queue.put(song)
            if not self.playing:
                self._ensure_playing()
            else:
                self._start_preload()
            return True

    async def enqueue_many(self, songs: List[Song]) -> int:
        added = 0
        for s in songs:
            if await self.enqueue(s):
                added += 1
            else:
                break
        return added

    def _start_preload(self):
        # 背景預載下一首（有歌曲在播時會比較慢）
        asyncio.create_task(self._preload_next())

    def _start_download(self, song: Song, slow: bool = False):
        task = asyncio.create_task(self._download(song, slow=slow))
        song.download_task = task

        def report_unhandled_error(done_task: asyncio.Task):
            if done_task.cancelled():
                return
            error = done_task.exception()
            if error:
                print(f"Download failed for {song.title}: {error}")

        task.add_done_callback(report_unhandled_error)
        return task

    async def _preload_next(self):
        if self.queue.empty():
            return
        next_song = self.queue._queue[0]
        if (
            not next_song.discarded
            and next_song.file_path is None
            and next_song.download_task is None
        ):
            self._start_download(next_song, slow=True)

    @staticmethod
    def _remove_cache_file(path: Optional[Path]):
        if path is None:
            return
        try:
            path.unlink(missing_ok=True)
        except OSError as error:
            print(f"Could not remove cache file {path}: {error}")

    @classmethod
    def _remove_partial_download(cls, file_id: str):
        for path in CACHE_DIR.glob(f"{file_id}.*"):
            cls._remove_cache_file(path)

    def _discard_song(self, song: Song):
        song.discarded = True
        self._remove_cache_file(song.file_path)
        song.file_path = None

    async def _create_audio_source(self, song: Song) -> discord.AudioSource:
        if song.file_path is None:
            raise RuntimeError(f"No audio file available for {song.title}")

        if MUSIC_AUDIO_MODE == "opus":
            ffmpeg_source = CachedOpusAudioSource(song.file_path)
        else:
            ffmpeg_source = CachedPCMAudioSource(song.file_path)
        first_frame_task = asyncio.create_task(asyncio.to_thread(ffmpeg_source.read))
        try:
            first_frame = await asyncio.shield(first_frame_task)
        except asyncio.CancelledError:
            try:
                await first_frame_task
            finally:
                ffmpeg_source.cleanup()
            raise
        except Exception:
            ffmpeg_source.cleanup()
            raise

        if not first_frame:
            ffmpeg_source.cleanup()
            raise RuntimeError(f"Audio source returned no packets for {song.title}")

        buffered_source = PrefetchedAudioSource(ffmpeg_source, first_frame)
        try:
            await asyncio.to_thread(buffered_source.wait_until_primed)
        except asyncio.CancelledError:
            buffered_source.cleanup()
            raise
        except Exception:
            buffered_source.cleanup()
            raise
        if MUSIC_AUDIO_MODE == "opus":
            return OpusVolumeSource(buffered_source, self.volume)
        return discord.PCMVolumeTransformer(buffered_source, volume=self.volume)

    async def _download(self, song: Song, slow: bool = False) -> Path:
        async with self._download_sem:
            if song.discarded:
                raise asyncio.CancelledError

            file_id = str(uuid.uuid4())

            def on_progress(progress: float):
                song.progress = progress

            # 下載與轉檔在獨立行程執行，避免搶走各伺服器送音執行緒的 GIL
            async def _do_download() -> Path:
                return Path(await self.bot.media_pool.run({
                    "action": "download",
                    "url": song.url,
                    "direct": song.direct if time.monotonic() - song.found_at < DIRECT_URL_SECONDS else None,
                    "slow": slow,
                    "cache_dir": str(CACHE_DIR),
                    "file_id": file_id,
                    "audio_mode": MUSIC_AUDIO_MODE,
                }, on_progress))

            worker = asyncio.create_task(_do_download())
            try:
                path = await asyncio.shield(worker)
            except asyncio.CancelledError:
                try:
                    path = await worker
                except Exception:
                    self._remove_partial_download(file_id)
                else:
                    self._remove_cache_file(path)
                    self._remove_partial_download(file_id)
                raise
            except Exception:
                self._remove_partial_download(file_id)
                raise

            if song.discarded:
                self._remove_cache_file(path)
                self._remove_partial_download(file_id)
                raise asyncio.CancelledError

            song.file_path = path
            song.progress = 100.0
            return path

    async def _wait_for_download(self, song: Song):
        """等下載完成；使用者按下一首或上一首時會提早返回。"""
        interrupted = asyncio.create_task(self._interrupt.wait())
        try:
            await asyncio.wait(
                {song.download_task, interrupted},
                return_when=asyncio.FIRST_COMPLETED,
            )
        finally:
            interrupted.cancel()
        if not self._interrupt.is_set():
            await asyncio.shield(song.download_task)

    async def _finish_song(self, song: Song):
        """歌曲結束或被切換後，決定它與接下來的歌要排在哪裡。"""
        action = self._action
        self.current = None
        self._buffered = None
        if action == "prev" and self.history:
            previous = self._take_previous()
            self._push_front(song)
            self._push_front(previous)
        elif self.loop_mode == 1 and action is None:    # 單曲循環
            self._push_front(song)
        else:
            if self.loop_mode == 2:                     # 清單循環
                self.queue.put_nowait(song)
            self._remember(song)
        if self.queue.empty():
            await self.update_control_panel()
        else:
            self.notify_web()       # 下一首馬上開始，屆時再更新 Discord 面板

    async def play_loop(self):
        generation = self._play_generation
        try:
            await self._play_songs()
        except Exception as error:
            # 任何意外都要恢復成可再次播放的狀態，否則之後點歌和按鈕全部失效
            traceback.print_exc()
            if generation != self._play_generation:
                return
            self._report_error("播放中斷", error)
            if self.current:
                self._discard_song(self.current)
            self.current = None
            self._buffered = None
            await self._drop_voice()
            self.playing = False
            await self.update_control_panel()

    def _report_error(self, what: str, error: Exception):
        """留在面板上給使用者看，下一首成功播放時清除。"""
        self.last_error = f"{what}：{str(error) or type(error).__name__}"[:300]

    async def _drop_voice(self):
        """清掉失敗的語音連線，否則 Discord 會一直認為已經連線。"""
        voice_client = self.voice_client or self.guild.voice_client
        self.voice_client = None
        if voice_client:
            try:
                await voice_client.disconnect(force=True)
            except Exception as error:
                print(f"Could not disconnect in guild {self.guild.id}: {error}")

    async def _play_songs(self):
        async with self.lock:
            if self.playing:
                return
            self.playing = True
            generation = self._play_generation

        has_started_track = False
        switched_by_user = False
        while generation == self._play_generation:
            try:
                song = await asyncio.wait_for(self.queue.get(), timeout=300)
            except asyncio.TimeoutError:
                if generation != self._play_generation:
                    break
                if self.keep_voice and self.voice_client and self.voice_client.is_connected():
                    continue
                break

            self.current = song
            self._buffered = None
            self._action = None
            self._interrupt.clear()
            if song.file_path is None:
                await self.update_control_panel()

            # 確保下載完成
            if song.file_path is None:
                if song.download_task is None:
                    self._start_download(song, slow=False)
                try:
                    await self._wait_for_download(song)
                except asyncio.CancelledError:
                    if generation != self._play_generation or song.discarded:
                        break
                    raise
                except Exception as error:
                    print(f"Could not prepare {song.title}: {error}")
                    self._report_error(f"無法載入 {song.title[:60]}", error)
                    self._discard_song(song)
                    self.current = None
                    await self.update_control_panel()
                    continue
            if generation != self._play_generation:
                break
            if song.discarded:
                self.current = None
                continue
            if self._interrupt.is_set():
                await self._finish_song(song)
                continue

            if not song.file_path or not song.file_path.exists():
                self._discard_song(song)
                self.current = None
                await self.update_control_panel()
                continue

            # 連線語音
            if not self.voice_client or not self.voice_client.is_connected():
                if song.requester.voice and song.requester.voice.channel:
                    try:
                        self.voice_client = await song.requester.voice.channel.connect()
                    except Exception as error:
                        print(f"Could not connect for {song.title}: {error!r}")
                        self._report_error("無法連線語音頻道", error)
                        await self._drop_voice()
                        self._discard_song(song)
                        self.current = None
                        await self.update_control_panel()
                        continue
                else:
                    self._discard_song(song)
                    self.current = None
                    await self.update_control_panel()
                    continue

            try:
                source = await self._create_audio_source(song)
            except asyncio.CancelledError:
                if generation != self._play_generation or song.discarded:
                    break
                raise
            except Exception as error:
                print(f"Could not initialize audio for {song.title}: {error}")
                self._report_error("無法讀取音檔", error)
                self._discard_song(song)
                self.current = None
                await self.update_control_panel()
                continue

            if has_started_track and not switched_by_user and not self._interrupt.is_set():
                try:
                    await asyncio.sleep(SONG_TRANSITION_PRELOAD_SECONDS)
                except asyncio.CancelledError:
                    source.cleanup()
                    raise
                if generation != self._play_generation:
                    source.cleanup()
                    break

            if self._interrupt.is_set():
                source.cleanup()
                await self._finish_song(song)
                continue

            active_voice_client = self.voice_client
            original_send_audio_packet = active_voice_client.send_audio_packet
            send_audio_packet_impl = type(active_voice_client).send_audio_packet
            packet_send_stats: dict[str, float] = {
                "over_5ms": 0,
                "over_10ms": 0,
                "max_ms": 0.0,
            }

            def tracked_send_audio_packet(
                _voice_client: discord.VoiceClient,
                data: bytes,
                *,
                encode: bool = True,
            ):
                started = time.perf_counter()
                self._keep_pace(_voice_client, started)
                try:
                    send_audio_packet_impl(
                        _voice_client,
                        data,
                        encode=encode,
                    )
                finally:
                    elapsed_ms = (time.perf_counter() - started) * 1000
                    packet_send_stats["max_ms"] = max(
                        packet_send_stats["max_ms"],
                        elapsed_ms,
                    )
                    if elapsed_ms > 5:
                        packet_send_stats["over_5ms"] += 1
                    if elapsed_ms > 10:
                        packet_send_stats["over_10ms"] += 1

            active_voice_client.send_audio_packet = MethodType(
                tracked_send_audio_packet,
                active_voice_client,
            )

            def restore_packet_sender():
                active_voice_client.send_audio_packet = original_send_audio_packet

            loop = asyncio.get_running_loop()
            track_ended = asyncio.Event()
            buffered_source = source.original

            def after_callback(error):
                restore_packet_sender()
                source.cleanup()        # 先關檔，主程式才刪得掉暫存檔
                try:
                    loop.call_soon_threadsafe(track_ended.set)
                except RuntimeError:
                    pass                # 機器人正在關閉
                if error:
                    print(f"Playback error: {error}")
                    self._report_error("播放錯誤", error)
                if isinstance(buffered_source, PrefetchedAudioSource):
                    print(
                        f"Audio buffer stats for {song.title}: "
                        f"buffer_waits_over_2ms={buffered_source.buffer_wait_count}, "
                        f"buffer_waits_over_10ms={buffered_source.buffer_wait_over_10ms_count}, "
                        f"buffer_wait_total_ms={buffered_source.buffer_wait_total_seconds * 1000:.1f}, "
                        f"buffer_wait_max_ms={buffered_source.buffer_wait_max_seconds * 1000:.1f}, "
                        f"read_gaps_over_22ms={buffered_source.read_gap_over_22ms_count}, "
                        f"read_gaps_over_30ms={buffered_source.read_gap_over_30ms_count}, "
                        f"read_gap_max_ms={buffered_source.read_gap_max_seconds * 1000:.1f}, "
                        f"packet_sends_over_5ms={packet_send_stats['over_5ms']}, "
                        f"packet_sends_over_10ms={packet_send_stats['over_10ms']}, "
                        f"packet_send_max_ms={packet_send_stats['max_ms']:.1f}, "
                        f"discord_ping_ms={active_voice_client.average_latency * 1000:.0f}"
                    )

            try:
                source.volume = self.volume
                active_voice_client.play(source, after=after_callback)
            except (discord.ClientException, discord.HTTPException) as error:
                restore_packet_sender()
                source.cleanup()
                print(f"Could not start playback for {song.title}: {error}")
                self._report_error("無法開始播放", error)
                self._discard_song(song)
                self.current = None
                await self.update_control_panel()
                continue
            has_started_track = True
            self.last_error = ""
            self._buffered = buffered_source
            self._track_ended = track_ended
            self._start_preload()
            await self.update_control_panel()
            self._encryption_task = asyncio.create_task(self._check_encryption(active_voice_client))

            # 等待播放結束
            while (
                not track_ended.is_set()
                and generation == self._play_generation
                and self.voice_client
                and (self.voice_client.is_playing() or self.voice_client.is_paused())
            ):
                try:
                    await asyncio.wait_for(track_ended.wait(), timeout=1.0)
                except asyncio.TimeoutError:
                    pass
            if self._interrupt.is_set():
                # stop() 之後播放執行緒還需要片刻才會關檔
                await self._wait_track_ended()

            if generation != self._play_generation or self.current is not song:
                continue

            switched_by_user = self._action is not None
            await self._finish_song(song)

        if generation == self._play_generation:
            self.playing = False
            if self.voice_client:
                await self.voice_client.disconnect()
                self.voice_client = None
            await self.update_control_panel()

    def _keep_pace(self, voice_client: discord.VoiceClient, now: float):
        """在送音執行緒中呼叫。送晚很多時順延後面的封包。

        discord.py 預設會把積欠的封包瞬間送完，聽起來就是卡一下再突然加速。
        """
        audio_player = voice_client._player
        if audio_player is None or not hasattr(audio_player, "_start"):
            return
        late = now - (audio_player._start + audio_player.DELAY * audio_player.loops)
        if late <= STALL_SECONDS:
            return
        if late > CATCH_UP_LIMIT:
            audio_player._start += late
        self.bot.worker_throttle.report_stall()
        self._stall_count += 1
        self._stall_max = max(self._stall_max, late)
        if now - self._stall_reported_at >= STALL_REPORT_INTERVAL:
            print(
                f"Playback stalls in guild {self.guild.id}: count={self._stall_count}, "
                f"max_ms={self._stall_max * 1000:.0f}, "
                f"background_jobs={len(self.bot.media_pool.busy_workers())}, "
                f"cpu_cores={self.bot.worker_throttle.cores:g}"
            )
            self._stall_reported_at = now
            self._stall_count = 0
            self._stall_max = 0.0

    async def _check_encryption(self, voice_client: discord.VoiceClient):
        """Discord 語音強制加密；金鑰沒準備好時聲音照送但沒人聽得到，而且不會有錯誤。"""
        await asyncio.sleep(ENCRYPTION_CHECK_DELAY)
        if voice_client is not self.voice_client or not voice_client.is_playing():
            return
        connection = voice_client._connection
        ready = connection.can_encrypt
        print(
            f"Voice encryption in guild {self.guild.id}: "
            f"protocol={connection.dave_protocol_version}, ready={ready}"
        )
        if connection.dave_protocol_version and not ready:
            self._report_error("聲音無法加密，其他人聽不到", RuntimeError("davey not ready"))
            await self.update_control_panel()

    async def _wait_track_ended(self):
        if self._track_ended is not None:
            try:
                await asyncio.wait_for(self._track_ended.wait(), timeout=1.5)
            except asyncio.TimeoutError:
                pass

    def _cancel_empty_voice_timeout(self):
        if self._empty_voice_task and not self._empty_voice_task.done():
            self._empty_voice_task.cancel()
        self._empty_voice_task = None

    def update_empty_voice_timer(self):
        voice_client = self.voice_client
        if not self.keep_voice or not voice_client or not voice_client.is_connected():
            self._cancel_empty_voice_timeout()
            return

        if any(not member.bot for member in voice_client.channel.members):
            self._cancel_empty_voice_timeout()
            return

        if not self._empty_voice_task or self._empty_voice_task.done():
            self._empty_voice_task = asyncio.create_task(self._leave_after_empty_timeout())

    async def _leave_after_empty_timeout(self):
        try:
            await asyncio.sleep(EMPTY_VOICE_TIMEOUT)
            voice_client = self.voice_client
            if (
                self.keep_voice
                and voice_client
                and voice_client.is_connected()
                and not any(not member.bot for member in voice_client.channel.members)
            ):
                self._empty_voice_task = None
                await self.stop()
        except asyncio.CancelledError:
            raise
        finally:
            if self._empty_voice_task is asyncio.current_task():
                self._empty_voice_task = None

    def _switch_song(self, action: str):
        self._action = action
        self._interrupt.set()
        if self._buffered is not None and self.voice_client:
            self.voice_client.stop()

    async def skip(self) -> bool:
        if self.current is None:
            return False
        self._switch_song("skip")
        return True

    async def previous(self, requester=None) -> bool:
        """回到上一首；沒有上一首時從頭播放目前歌曲。"""
        if self.current is None:
            if not self.history:
                return False
            return await self.replay(self.history[-1].song_id, requester or self.history[-1].requester)
        if not self.history:
            return await self.seek_to(0)
        self._switch_song("prev")
        return True

    async def stop(self):
        self.keep_voice = False
        self._cancel_empty_voice_timeout()
        self._play_generation += 1
        songs_to_discard = []
        if self.current:
            songs_to_discard.append(self.current)
        songs_to_discard.extend(self.queue._queue)
        songs_to_discard.extend(self.history)
        if self.current:                # 停止後清單仍保留播過的歌，之後可以重播
            self.history = [s for s in self.history if s is not self.current][-(MAX_HISTORY - 1):]
            self.history.append(self.current)
        for song in songs_to_discard:
            song.discarded = True

        play_task = self._play_task
        if play_task and play_task is not asyncio.current_task() and not play_task.done():
            play_task.cancel()
            try:
                await play_task
            except asyncio.CancelledError:
                pass
        self._play_task = None
        async with self.lock:
            while not self.queue.empty():
                self.queue.get_nowait()
            if self.voice_client:
                self.voice_client.stop()
                await self._wait_track_ended()
                await self.voice_client.disconnect()
                self.voice_client = None
            for song in songs_to_discard:
                self._remove_cache_file(song.file_path)
                song.file_path = None
            self.playing = False
            self.current = None
            self._buffered = None
            self._track_ended = None
            await self.update_control_panel()

    async def set_volume(self, delta: float) -> bool:
        return await self.set_volume_to(self.volume + delta)

    async def set_volume_to(self, volume: float) -> bool:
        self.volume = round(max(0.0, min(1.0, volume)), 2)
        source = self.voice_client.source if self.voice_client else None
        if isinstance(source, (OpusVolumeSource, discord.PCMVolumeTransformer)):
            source.volume = self.volume
        await self.update_control_panel()
        return True

    async def set_paused(self, paused: bool) -> bool:
        if self.status not in ("playing", "paused"):
            return False
        if paused and self.status == "playing":
            self.voice_client.pause()
        elif not paused and self.status == "paused":
            self.voice_client.resume()
        await self.update_control_panel()
        return True

    async def toggle_pause(self) -> bool:
        return await self.set_paused(self.status == "playing")

    async def set_loop_mode(self, mode: int):
        self.loop_mode = mode % 3
        await self.update_control_panel()

    async def seek(self, seconds: float) -> bool:
        """相對目前位置快轉（正）或倒退（負）。"""
        return await self.seek_to(self.position + seconds)

    async def seek_to(self, seconds: float) -> bool:
        if self.status not in ("playing", "paused"):
            return False
        seconds = max(0.0, seconds)
        if self.duration:
            seconds = min(seconds, self.duration)
        self._buffered.seek(int(seconds * FRAMES_PER_SECOND))
        self.notify_web()
        return True

    def notify_web(self):
        self.bot.web_panel.notify(self.guild.id)

    async def update_control_panel(self):
        """立即通知網頁；Discord 面板在背景合併更新，不會拖慢播放控制。"""
        self.notify_web()
        if not self.control_message:
            return
        self._panel_dirty = True
        if not self._panel_task or self._panel_task.done():
            self._panel_task = asyncio.create_task(self._refresh_panel())

    async def _refresh_panel(self):
        while self._panel_dirty:
            await asyncio.sleep(PANEL_UPDATE_DELAY)
            self._panel_dirty = False
            message, embed = self.control_message, self.build_embed()
            content = (message.id, embed.to_dict())
            if content == self._panel_shown:
                continue
            try:
                await message.edit(embed=embed, view=ControlView(self))
                self._panel_shown = content
            except Exception as error:
                print(f"Could not update music panel in guild {self.guild.id}: {error}")
                if (
                    isinstance(error, discord.NotFound)
                    or getattr(error, "status", None) == 429
                    or getattr(error, "code", None) == OLD_MESSAGE_EDIT_LIMIT
                ):
                    await self._replace_panel(message)
            await asyncio.sleep(PANEL_UPDATE_INTERVAL)

    async def _replace_panel(self, old: discord.Message):
        """面板被刪除，或太舊而被 Discord 限制編輯時，改發一則新的。"""
        embed = self.build_embed()
        try:
            message = await old.channel.send(embed=embed, view=ControlView(self))
        except Exception as error:
            print(f"Could not replace music panel in guild {self.guild.id}: {error}")
            return
        self.control_message = message
        self._panel_shown = (message.id, embed.to_dict())
        self.bot.save_panel_state(self.guild.id, message.channel.id, message.id)
        try:
            await old.delete()
        except discord.HTTPException:
            pass

    def use_panel(self, message: discord.Message):
        self.control_message = message
        self.music_channel_id = message.channel.id
        self.bot.save_panel_state(self.guild.id, message.channel.id, message.id)

    async def acknowledge(self, interaction: Interaction):
        """先回覆 Discord 已收到。回覆失敗時動作仍要執行，否則按鈕看起來就像壞掉。"""
        try:
            await interaction.response.defer()
            return
        except discord.InteractionResponded:
            return
        except discord.HTTPException as error:
            interaction.extras["unacknowledged"] = True
            print(f"Button could not be acknowledged in guild {self.guild.id}: {error}")
            if error.code == ALREADY_ACKNOWLEDGED:
                print("Another program is using the same bot token. Stop the extra one.")
                self.last_error = "有另一個機器人程式使用同一個 Token，請關掉多餘的那個"

    async def tell(self, interaction: Interaction, text: str):
        if interaction.extras.get("unacknowledged"):
            return
        await interaction.followup.send(text, ephemeral=True)

    async def show_on_click(self, interaction: Interaction):
        """按鈕的結果透過互動回應更新，馬上看得到，也不占用訊息編輯額度。"""
        if interaction.extras.get("unacknowledged"):
            await self.update_control_panel()
            return
        embed = self.build_embed()
        try:
            await interaction.edit_original_response(embed=embed, view=ControlView(self))
        except discord.HTTPException as error:
            print(f"Could not update music panel in guild {self.guild.id}: {error}")
            return
        if self.control_message and interaction.message.id == self.control_message.id:
            self._panel_shown = (interaction.message.id, embed.to_dict())

    def build_embed(self) -> discord.Embed:
        embed = discord.Embed(title="音樂控制面板", color=0x5865F2)
        auth = self.bot.web_panel.auth
        if auth:
            embed.description = f"[網頁控制台：同步歌詞、點歌與播放控制]({auth.public_url}/)"
        if self.current:
            progress = f"{self.current.progress:.0f}%" if self.current.progress < 100 else "已就緒"
            embed.add_field(
                name="已暫停" if self.status == "paused" else "正在播放",
                value=f"**{self.current.title}**\n載入進度：{progress}",
                inline=False
            )
        else:
            embed.add_field(name="正在播放", value="目前沒有歌曲", inline=False)

        qsize = self.queue.qsize()
        embed.add_field(name="佇列", value=f"{qsize} 首", inline=True)
        volume_text = f"{round(self.volume * 100)}%"
        embed.add_field(name="音量", value=volume_text, inline=True)
        loop_text = ["關閉", "單曲循環", "清單循環"][self.loop_mode]
        embed.add_field(name="循環", value=loop_text, inline=True)
        if self.last_error:
            embed.add_field(name="上次錯誤", value=self.last_error, inline=False)
        return embed


# ==================== UI 按鈕 ====================
class ControlView(View):
    def __init__(self, player: Optional[GuildMusicPlayer] = None):
        super().__init__(timeout=None)
        self.player = player        # None 代表通用版本，接住沒有紀錄的舊面板

    async def interaction_check(self, interaction: Interaction) -> bool:
        if self.player is not None:
            return True
        if interaction.guild is None:
            return False
        player = bot.get_player(interaction.guild)
        if player.control_message is None:
            player.use_panel(interaction.message)
        custom_id = interaction.data["custom_id"]
        for button in ControlView(player).children:
            if button.custom_id == custom_id:
                await button.callback(interaction)
        return False                # 已經處理完，不再執行通用版本的按鈕

    async def on_error(self, interaction: Interaction, error: Exception, item):
        traceback.print_exception(error)
        if interaction.guild:
            player = bot.get_player(interaction.guild)
            player._report_error(f"按鈕「{getattr(item, 'label', '')}」失敗", error)
            await player.update_control_panel()

    @discord.ui.button(label="隨機播放", style=ButtonStyle.secondary, emoji="🔀", row=0, custom_id="music:shuffle")
    async def shuffle(self, interaction: Interaction, button: Button):
        await self.player.acknowledge(interaction)
        await self.player.shuffle()
        await self.player.show_on_click(interaction)

    @discord.ui.button(label="-10%", style=ButtonStyle.secondary, emoji="🔉", row=0, custom_id="music:volume_down")
    async def vol_down(self, interaction: Interaction, button: Button):
        await self.player.acknowledge(interaction)
        await self.player.set_volume(-0.1)
        await self.player.show_on_click(interaction)

    @discord.ui.button(label="暫停", style=ButtonStyle.primary, emoji="⏸️", row=0, custom_id="music:pause")
    async def pause(self, interaction: Interaction, button: Button):
        await self.player.acknowledge(interaction)
        await self.player.toggle_pause()
        await self.player.show_on_click(interaction)

    @discord.ui.button(label="+10%", style=ButtonStyle.secondary, emoji="🔊", row=0, custom_id="music:volume_up")
    async def vol_up(self, interaction: Interaction, button: Button):
        await self.player.acknowledge(interaction)
        await self.player.set_volume(0.1)
        await self.player.show_on_click(interaction)

    @discord.ui.button(label="上一首", style=ButtonStyle.secondary, emoji="⏮️", row=1, custom_id="music:previous")
    async def prev(self, interaction: Interaction, button: Button):
        await self.player.acknowledge(interaction)
        in_voice = getattr(interaction.user, "voice", None)
        if not await self.player.previous(interaction.user if in_voice else None):
            await self.player.tell(interaction, "沒有上一首歌曲。")

    @discord.ui.button(label="-10秒", style=ButtonStyle.secondary, emoji="⏪", row=1, custom_id="music:seek_back")
    async def seek_back(self, interaction: Interaction, button: Button):
        await self.player.acknowledge(interaction)
        if not await self.player.seek(-SEEK_STEP_SECONDS):
            await self.player.tell(interaction, "目前沒有正在播放的歌曲。")

    @discord.ui.button(label="重複模式", style=ButtonStyle.secondary, emoji="🔁", row=1, custom_id="music:loop")
    async def loop(self, interaction: Interaction, button: Button):
        await self.player.acknowledge(interaction)
        await self.player.set_loop_mode(self.player.loop_mode + 1)
        await self.player.show_on_click(interaction)

    @discord.ui.button(label="+10秒", style=ButtonStyle.secondary, emoji="⏩", row=1, custom_id="music:seek_forward")
    async def seek_fwd(self, interaction: Interaction, button: Button):
        await self.player.acknowledge(interaction)
        if not await self.player.seek(SEEK_STEP_SECONDS):
            await self.player.tell(interaction, "目前沒有正在播放的歌曲。")

    @discord.ui.button(label="下一首", style=ButtonStyle.secondary, emoji="⏭️", row=1, custom_id="music:next")
    async def next(self, interaction: Interaction, button: Button):
        await self.player.acknowledge(interaction)
        await self.player.skip()
        await self.player.show_on_click(interaction)

    @discord.ui.button(label="面板更新", style=ButtonStyle.secondary, emoji="🔄", row=2, custom_id="music:refresh")
    async def refresh(self, interaction: Interaction, button: Button):
        await self.player.acknowledge(interaction)
        await self.player.show_on_click(interaction)

    @discord.ui.button(label="待播清單", style=ButtonStyle.secondary, emoji="📋", row=2, custom_id="music:queue")
    async def show_queue(self, interaction: Interaction, button: Button):
        q = list(self.player.queue._queue)[:15]
        if not q and not self.player.current:
            return await interaction.response.send_message("佇列是空的", ephemeral=True)
        text = ""
        if self.player.current:
            text += f"**正在播放**：{self.player.current.title}\n\n"
        for i, s in enumerate(q, 1):
            text += f"{i}. {s.title}\n"
        await interaction.response.send_message(text or "空的", ephemeral=True)

    @discord.ui.button(label="停止播放", style=ButtonStyle.danger, emoji="⏹️", row=2, custom_id="music:stop")
    async def stop(self, interaction: Interaction, button: Button):
        await self.player.acknowledge(interaction)
        await self.player.stop()
        await self.player.show_on_click(interaction)


class MusicBot(commands.Bot):
    def __init__(self):
        intents = discord.Intents.default()
        intents.message_content = True
        intents.voice_states = True
        super().__init__(command_prefix="!", intents=intents)
        self.players: dict[int, GuildMusicPlayer] = {}
        self._panels_restored = False
        self.media_pool = MediaWorkerPool()
        self.worker_throttle = WorkerThrottle(self.media_pool, self.is_any_playing)
        self.web_panel = WebPanel(self, add_from_web, replay_from_web)
        print(f"Audio output mode: {MUSIC_AUDIO_MODE}")
        try:
            self._music_state = json.loads(STATE_FILE.read_text(encoding="utf-8"))
        except FileNotFoundError:
            self._music_state = {}
        except (json.JSONDecodeError, OSError) as error:
            print(f"Music state could not be loaded from {STATE_FILE}: {error}")
            self._music_state = {}

    async def setup_hook(self):
        self.media_pool.prewarm()
        self.worker_throttle.start()
        print(f"CPU cores available: {self.worker_throttle.cores:g}")
        self.add_view(ControlView())        # 任何舊面板的按鈕都能用
        await self.web_panel.start()
        await self.tree.sync()
        print("Slash commands synced.")

    async def close(self):
        await self.web_panel.close()
        await super().close()
        self.worker_throttle.close()
        self.media_pool.close()

    def is_any_playing(self) -> bool:
        return any(player.status == "playing" for player in list(self.players.values()))

    def save_panel_state(self, guild_id: int, channel_id: int, message_id: int):
        self._music_state[str(guild_id)] = {
            "channel_id": channel_id,
            "message_id": message_id,
        }
        try:
            STATE_FILE.write_text(
                json.dumps(self._music_state, ensure_ascii=False, indent=2),
                encoding="utf-8",
            )
        except OSError as error:
            print(f"Music panel state could not be saved to {STATE_FILE}: {error}")

    async def restore_music_panels(self):
        if self._panels_restored:
            return
        self._panels_restored = True

        for guild in self.guilds:
            player = self.get_player(guild)
            saved = self._music_state.get(str(guild.id), {})
            channel = guild.get_channel(saved.get("channel_id"))
            if channel is None and saved.get("channel_id"):
                try:
                    channel = await self.fetch_channel(saved["channel_id"])
                except discord.HTTPException as error:
                    print(f"Could not restore music channel in guild {guild.id}: {error}")
            if channel is None:
                channel = discord.utils.find(
                    lambda c: "點播頻道" in c.name or c.topic == MUSIC_CHANNEL_TOPIC,
                    guild.text_channels,
                )

            message = None
            if isinstance(channel, discord.TextChannel):
                player.music_channel_id = channel.id
                message_id = saved.get("message_id")
                if message_id:
                    try:
                        message = await channel.fetch_message(message_id)
                    except discord.HTTPException as error:
                        print(f"Could not restore music panel in guild {guild.id}: {error}")

                if message is None:
                    try:
                        async for candidate in channel.history(limit=100):
                            if (
                                candidate.author == self.user
                                and candidate.embeds
                                and candidate.embeds[0].title == "音樂控制面板"
                            ):
                                message = candidate
                                break
                    except discord.HTTPException as error:
                        print(f"Could not search for music panel in guild {guild.id}: {error}")

            if message is None and isinstance(channel, discord.TextChannel):
                try:
                    message = await channel.send(embed=player.build_embed(), view=ControlView(player))
                except discord.HTTPException as error:
                    print(f"Could not create music panel in guild {guild.id}: {error}")

            if message is None or not isinstance(channel, discord.TextChannel):
                print(f"No saved music panel found for guild {guild.id}.")
                continue

            player.control_message = message
            view = ControlView(player)
            self.add_view(view, message_id=message.id)      # 更新失敗時按鈕仍要能用
            try:
                await message.edit(embed=player.build_embed(), view=view)
            except discord.HTTPException as error:
                print(f"Could not update music panel in guild {guild.id}: {error}")
                continue
            self.save_panel_state(guild.id, channel.id, message.id)

    def get_player(self, guild: discord.Guild) -> GuildMusicPlayer:
        if guild.id not in self.players:
            self.players[guild.id] = GuildMusicPlayer(self, guild)
        return self.players[guild.id]


def pick_voice_channel(guild: discord.Guild, get_channel=None):
    """決定從網頁播放時要用的語音頻道；不能播放時拋出 ValueError。

    get_channel 會即時確認使用者所在的語音頻道；擁有者從管理頁操作時為 None。
    """
    if get_channel is not None:
        channel = get_channel()
    else:
        player = bot.players.get(guild.id)
        if player and player.voice_client and player.voice_client.is_connected():
            return player.voice_client.channel

        # 機器人不在語音頻道時，加入目前最多人的那個
        def human_count(voice_channel):
            return sum(not member.bot for member in voice_channel.members)

        channel = max(guild.voice_channels, key=human_count, default=None)
        if channel is None or human_count(channel) == 0:
            raise ValueError("請先有人加入語音頻道，機器人才知道要去哪裡播放")
    permissions = channel.permissions_for(guild.me)
    if not permissions.connect or not permissions.speak:
        raise ValueError("機器人沒有這個語音頻道的連線或說話權限")
    return channel


async def replay_from_web(guild: discord.Guild, song_id: str, requester: str, get_channel=None):
    """從網頁重播清單上的歌；song_id 為空時重播最近一首。"""
    player = bot.get_player(guild)
    channel = pick_voice_channel(guild, get_channel)
    if not song_id and player.history:
        song_id = player.history[-1].song_id
    if not await player.replay(song_id, WebRequester(SimpleNamespace(channel=channel), requester)):
        raise ValueError("這首歌已經不在清單上")


async def add_from_web(guild: discord.Guild, query: str, requester: str, get_channel=None) -> str:
    """網頁點歌。回傳要顯示的訊息；無法點歌時拋出 ValueError。"""
    pick_voice_channel(guild, get_channel)
    infos = await resolve_query(query, playlist=is_playlist_query(query))
    if not infos:
        raise ValueError("找不到這首歌，請換個關鍵字或連結（不支援直播）")
    channel = pick_voice_channel(guild, get_channel)    # 查歌需要幾秒，期間使用者可能已離開
    songs = songs_from_infos(
        infos, query, WebRequester(SimpleNamespace(channel=channel), requester),
    )
    if not songs:
        raise ValueError("歌曲超過時長限制")
    added = await bot.get_player(guild).enqueue_many(songs)
    if added == 0:
        raise ValueError("佇列已滿")
    await bot.get_player(guild).update_control_panel()
    return f"已加入：{songs[0].title}" if added == 1 else f"已加入 {added} 首歌曲"


bot = MusicBot()


@dataclass
class WebRequester:
    """網頁點歌時代替 discord.Member，提供播放流程需要的欄位。"""
    voice: SimpleNamespace
    display_name: str = "網頁"


def is_playlist_query(query: str) -> bool:
    return "list=" in query or "playlist" in query.lower()


def songs_from_infos(infos: List[dict], query: str, requester) -> List[Song]:
    songs = []
    for info in infos:
        duration = info.get("duration") or 0
        if duration > MAX_DURATION:
            continue
        songs.append(Song(
            title=info.get("title", "Unknown"),
            url=info.get("webpage_url") or info.get("url") or query,
            duration=duration,
            requester=requester,
            thumbnail=info.get("thumbnail") or "",
            artist=info.get("artist") or info.get("channel") or "",
            track=info.get("track") or "",
            channel=info.get("channel") or info.get("uploader") or "",
            views=info.get("view_count") or 0,
            released=info.get("upload_date") or "",
            direct=info.get("direct"),
        ))
    return songs


async def resolve_query(query: str, playlist: bool = False) -> List[dict]:
    """回傳歌曲 info 列表（支援 playlist）"""
    try:
        return await bot.media_pool.run({
            "action": "resolve",
            "query": query,
            "playlist": playlist,
            "max_entries": MAX_PLAYLIST_SIZE,
        })
    except Exception as e:
        print(f"Extract error: {e}")
        return []


@bot.tree.command(name="play", description="點播音樂（支援 URL / 關鍵字 / 播放清單）")
@app_commands.describe(query="YouTube / SoundCloud / 其他連結或搜尋關鍵字")
async def play(interaction: Interaction, query: str):
    await interaction.response.defer(thinking=True)

    if not interaction.user.voice or not interaction.user.voice.channel:
        return await interaction.followup.send("請先加入語音頻道。")

    infos = await resolve_query(query, playlist=is_playlist_query(query))
    if not infos:
        return await interaction.followup.send("無法解析音源。")

    player = bot.get_player(interaction.guild)
    songs = songs_from_infos(infos, query, interaction.user)

    if not songs:
        return await interaction.followup.send("沒有可播放的歌曲（可能超過時長限制）。")

    added = await player.enqueue_many(songs)
    if added == 0:
        return await interaction.followup.send("佇列已滿。")

    if len(songs) == 1:
        msg = f"已加入：**{songs[0].title}**"
    else:
        msg = f"已匯入播放清單，共加入 **{added}** 首歌曲。"

    await interaction.followup.send(msg)


@bot.tree.command(name="stay_voice", description="讓機器人留在你的語音頻道，空頻道 24 小時後離開")
async def stay_voice(interaction: Interaction):
    await interaction.response.defer(ephemeral=True)

    if not interaction.guild or not interaction.user.voice or not interaction.user.voice.channel:
        return await interaction.followup.send("請先加入語音頻道。", ephemeral=True)

    player = bot.get_player(interaction.guild)
    channel = interaction.user.voice.channel
    try:
        if player.voice_client and player.voice_client.is_connected():
            if player.voice_client.channel != channel:
                await player.voice_client.move_to(channel)
        else:
            player.voice_client = await channel.connect()
    except (discord.ClientException, discord.HTTPException) as error:
        print(f"Could not connect to voice channel in guild {interaction.guild.id}: {error}")
        return await interaction.followup.send("無法加入語音頻道，請確認機器人有連線權限。", ephemeral=True)

    player.keep_voice = True
    player.update_empty_voice_timer()
    await interaction.followup.send(
        "已啟用語音常駐。最後一位使用者離開後，機器人最多會停留 24 小時。",
        ephemeral=True,
    )


# 建立點播頻道需要的權限；名稱照 Discord 中文介面
PANEL_PERMISSIONS = {
    "manage_channels": "管理頻道",
    "view_channel": "檢視頻道",
    "send_messages": "傳送訊息",
    "embed_links": "嵌入連結",
}


@bot.tree.command(name="setup_music_channel", description="建立專用點播頻道（含常駐 UI）")
async def setup_music_channel(interaction: Interaction):
    await interaction.response.defer()
    guild = interaction.guild
    allowed = guild.me.guild_permissions
    missing = [label for name, label in PANEL_PERMISSIONS.items() if not getattr(allowed, name)]
    if missing:
        await interaction.followup.send(
            f"沒辦法建立點播頻道，機器人缺少權限：**{'、'.join(missing)}**\n"
            "請管理員到「伺服器設定 → 身分組」，打開機器人身分組的這些權限，再執行一次。"
        )
        return

    # 建立頻道；Discord 不允許機器人設定自己沒有的權限，所以「管理訊息」有才加
    own = dict.fromkeys(("view_channel", "send_messages", "embed_links"), True)
    if allowed.manage_messages:
        own["manage_messages"] = True       # 用來清掉點歌訊息，沒有也能點歌
    overwrites = {
        guild.default_role: discord.PermissionOverwrite(send_messages=True, view_channel=True),
        guild.me: discord.PermissionOverwrite(**own),
    }
    channel = None
    try:
        channel = await guild.create_text_channel(
            name="點播頻道",
            overwrites=overwrites,
            topic=MUSIC_CHANNEL_TOPIC
        )
        player = bot.get_player(guild)
        msg = await channel.send(embed=player.build_embed(), view=ControlView(player))
    except discord.Forbidden as error:
        print(f"[點播頻道] {guild.id} 被 Discord 拒絕：{error}")
        await interaction.followup.send(
            "Discord 拒絕了這個操作。請管理員確認機器人身分組有「管理頻道」「傳送訊息」「嵌入連結」權限，再執行一次。"
            + (f"\n剛才建立的 {channel.mention} 還不能用，可以直接刪掉。" if channel else "")
        )
        return

    player.music_channel_id = channel.id
    player.control_message = msg
    bot.save_panel_state(guild.id, channel.id, msg.id)

    note = "" if allowed.manage_messages else "\n機器人沒有「管理訊息」權限，所以不會自動清掉大家的點歌訊息。"
    await interaction.followup.send(f"已建立點播頻道：{channel.mention}\n在頻道裡傳連結或關鍵字就會直接播放。{note}")


@bot.tree.command(name="skip", description="跳過目前歌曲")
async def skip(interaction: Interaction):
    player = bot.get_player(interaction.guild)
    await player.skip()
    await interaction.response.send_message("已跳過。")


@bot.tree.command(name="stop", description="停止播放並清空佇列")
async def stop(interaction: Interaction):
    player = bot.get_player(interaction.guild)
    await player.stop()
    await interaction.response.send_message("已停止。")


@bot.tree.command(name="queue", description="查看佇列")
async def queue_cmd(interaction: Interaction):
    player = bot.get_player(interaction.guild)
    q = list(player.queue._queue)[:20]
    lines = []
    if player.current:
        lines.append(f"**正在播放**：{player.current.title}")
    for i, s in enumerate(q, 1):
        lines.append(f"{i}. {s.title}")
    await interaction.response.send_message("\n".join(lines) or "佇列是空的。")


@bot.event
async def on_message(message: discord.Message):
    if message.author.bot or not message.guild:
        return

    player = bot.get_player(message.guild)
    if player.music_channel_id and message.channel.id == player.music_channel_id:
        content = message.content.strip()
        if not content:
            return

        # 刪除使用者訊息保持乾淨（可選）
        try:
            await message.delete()
        except Exception:
            pass

        # 直接當成點播
        if not message.author.voice or not message.author.voice.channel:
            await message.channel.send(f"{message.author.mention} 請先加入語音頻道。", delete_after=8)
            return

        status_message = await message.channel.send(
            f"正在載入音源，請稍候……" 
        )

        infos = await resolve_query(content, playlist=is_playlist_query(content))
        if not infos:
            await status_message.edit(content="無法解析音源。")
            asyncio.create_task(status_message.delete(delay=6))
            return

        songs = songs_from_infos(infos, content, message.author)

        added = await player.enqueue_many(songs)
        if added:
            await status_message.edit(content=f"✅ 已加入 {added} 首")
            asyncio.create_task(status_message.delete(delay=6))
            await player.update_control_panel()
        else:
            await status_message.edit(content="佇列已滿或無法加入。")
            asyncio.create_task(status_message.delete(delay=6))

    await bot.process_commands(message)


@bot.event
async def on_voice_state_update(
    member: discord.Member,
    before: discord.VoiceState,
    after: discord.VoiceState,
):
    bot.web_panel.voice_changed(member.guild.id, member.id)
    if member.bot:
        return

    player = bot.players.get(member.guild.id)
    if not player or not player.voice_client or not player.voice_client.is_connected():
        return

    voice_channel = player.voice_client.channel
    if before.channel != voice_channel and after.channel != voice_channel:
        return

    has_humans = any(not voice_member.bot for voice_member in voice_channel.members)
    if has_humans:
        player.update_empty_voice_timer()
    elif player.keep_voice:
        player.update_empty_voice_timer()
    else:
        await player.stop()


@bot.event
async def on_ready():
    print(f"Logged in as {bot.user} (ID: {bot.user.id})")
    await bot.restore_music_panels()
    # 啟動時載入的物件不會再變動，不必反覆掃描；否則每次記憶體回收都會讓送音停一下
    gc.collect()
    gc.freeze()


if __name__ == "__main__":
    if not TOKEN:
        print("請設定環境變數 DISCORD_TOKEN")
        print(f"Running script: {Path(__file__).resolve()}")
        print(f"Expected .env file: {ENV_FILE}")
        print(f".env file exists: {ENV_FILE.is_file()}")
        print(
            "DISCORD_TOKEN in .env is non-empty: "
            f"{bool((dotenv_values(ENV_FILE).get('DISCORD_TOKEN') or '').strip())}"
        )
        print(
            "DISCORD_TOKEN process variable is non-empty: "
            f"{bool(os.getenv('DISCORD_TOKEN', '').strip())}"
        )
        print(f"Working directory: {Path.cwd()}")
    else:
        bot.run(TOKEN)
