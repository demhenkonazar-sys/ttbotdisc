import discord
from discord.ext import commands
from discord import app_commands
import aiohttp
import asyncio
import re
import io
import logging
import tempfile
import os
from datetime import datetime, timezone
from concurrent.futures import ThreadPoolExecutor

import yt_dlp

from config import BOT_TOKEN, PREFIX, MAX_FILE_SIZE_MB, DOWNLOAD_TIMEOUT

# ──────────────────────────────────────────
#  Logging
# ──────────────────────────────────────────
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
    handlers=[
        logging.FileHandler("bot.log", encoding="utf-8"),
        logging.StreamHandler(),
    ],
)
log = logging.getLogger(__name__)

# yt-dlp logger (quiet)
class _YTDLPLogger:
    def debug(self, msg):
        if msg.startswith("[debug]"):
            return
        log.debug("yt-dlp: %s", msg)
    def warning(self, msg):
        log.warning("yt-dlp: %s", msg)
    def error(self, msg):
        log.error("yt-dlp: %s", msg)

# Thread pool for blocking yt-dlp calls
_executor = ThreadPoolExecutor(max_workers=3)

# ──────────────────────────────────────────
#  Intents & Bot
# ──────────────────────────────────────────
intents = discord.Intents.default()
intents.message_content = True

bot = commands.Bot(command_prefix=PREFIX, intents=intents, help_command=None)

# ──────────────────────────────────────────
#  Regex – TikTok URL detection
# ──────────────────────────────────────────
TIKTOK_PATTERN = re.compile(
    r"(https?://)?(www\.)?(vm\.tiktok\.com|tiktok\.com|vt\.tiktok\.com)"
    r"[^\s]*",
    re.IGNORECASE,
)


# ──────────────────────────────────────────────────────
#  yt-dlp: один вызов = extract + download (надёжно!)
#  Куки и JS-challenge сохраняются внутри одной сессии
# ──────────────────────────────────────────────────────
_YTDLP_HEADERS = {
    "User-Agent": (
        "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
        "AppleWebKit/537.36 (KHTML, like Gecko) "
        "Chrome/125.0.0.0 Safari/537.36"
    ),
}


def _ytdlp_fetch(url: str, attempt: int = 1) -> tuple[dict | None, bytes | None]:
    """
    Скачивает видео и мету за один вызов yt-dlp.
    Возвращает (info_dict, video_bytes).
    Делает до 3 попыток — TikTok иногда выдаёт challenge страницу.
    """
    import tempfile, os as _os, time

    max_attempts = 3
    last_exc = None

    for attempt in range(1, max_attempts + 1):
        with tempfile.TemporaryDirectory() as tmp:
            out_tmpl = _os.path.join(tmp, "video.%(ext)s")
            ydl_opts = {
                "quiet": True,
                "no_warnings": True,
                "logger": _YTDLPLogger(),
                "outtmpl": out_tmpl,
                "format": "bestvideo[ext=mp4]+bestaudio[ext=m4a]/best[ext=mp4]/best",
                "merge_output_format": "mp4",
                "http_headers": _YTDLP_HEADERS,
                "socket_timeout": 30,
                # Случайный sleep между запросами помогает обойти rate-limit
                "sleep_interval": 1,
                "max_sleep_interval": 3,
            }
            try:
                with yt_dlp.YoutubeDL(ydl_opts) as ydl:
                    info = ydl.extract_info(url, download=True)
                    if not info:
                        continue

                    meta = {
                        "title": info.get("title", "TikTok Video"),
                        "author": info.get("uploader_id") or info.get("uploader", ""),
                        "likes": info.get("like_count", 0) or 0,
                        "comments": info.get("comment_count", 0) or 0,
                        "shares": info.get("repost_count", 0) or 0,
                        "views": info.get("view_count", 0) or 0,
                        "duration": int(info.get("duration", 0) or 0),
                        "cover": info.get("thumbnail", ""),
                        "music_title": info.get("track") or "",
                    }

                    files = _os.listdir(tmp)
                    if files:
                        fpath = _os.path.join(tmp, files[0])
                        with open(fpath, "rb") as f:
                            log.info("[yt-dlp] попытка %d/%d — успех", attempt, max_attempts)
                            return meta, f.read()

                    return meta, None

            except Exception as exc:
                last_exc = exc
                err_str = str(exc)
                if "rehydration" in err_str or "Unexpected response" in err_str:
                    # TikTok временно заблокировал — ждём и повторяем
                    wait = 10
                    log.warning("[yt-dlp] попытка %d/%d: bot-detection, жду %ds…",
                                attempt, max_attempts, wait)
                    time.sleep(wait)
                    continue
                else:
                    # Другая ошибка — смысла повторять нет
                    log.warning("[yt-dlp] ошибка: %s", exc)
                    return None, None

    log.warning("[yt-dlp] все %d попытки провалились: %s", max_attempts, last_exc)
    return None, None


async def _fetch_tiktok_mobile_api(video_id: str) -> tuple[dict | None, str | None]:
    """
    Прямой запрос к мобильному API TikTok — без внешних сервисов.
    Возвращает (meta, video_url) или (None, None).
    """
    endpoints = [
        f"https://api16-normal-c-useast1a.tiktokv.com/aweme/v1/feed/?aweme_id={video_id}&iid=0&device_id=0",
        f"https://api22-normal-c-useast2a.tiktokv.com/aweme/v1/feed/?aweme_id={video_id}&iid=0&device_id=0",
    ]
    headers = {
        "User-Agent": "com.ss.android.ugc.trill/2023501 (Linux; U; Android 13; en_US; Pixel 7; Build/TQ3A.230805.001.A1; Cronet/58.0.2991.0)",
        "Accept": "application/json",
    }
    try:
        async with aiohttp.ClientSession() as session:
            for endpoint in endpoints:
                try:
                    async with session.get(
                        endpoint, headers=headers,
                        timeout=aiohttp.ClientTimeout(total=15),
                        ssl=False,
                    ) as r:
                        if r.status != 200:
                            continue
                        data = await r.json(content_type=None)
                        items = data.get("aweme_list", [])
                        if not items:
                            continue
                        item = items[0]
                        video = item.get("video", {})
                        play_url = (
                            video.get("play_addr_h264", {}).get("url_list", [None])[0]
                            or video.get("download_addr", {}).get("url_list", [None])[0]
                            or video.get("play_addr", {}).get("url_list", [None])[0]
                        )
                        if not play_url:
                            continue
                        stats = item.get("statistics", {})
                        author = item.get("author", {})
                        music = item.get("music", {})
                        meta = {
                            "title": item.get("desc", "TikTok Video"),
                            "author": author.get("unique_id", ""),
                            "likes": stats.get("digg_count", 0),
                            "comments": stats.get("comment_count", 0),
                            "shares": stats.get("share_count", 0),
                            "views": stats.get("play_count", 0),
                            "duration": video.get("duration", 0) // 1000,
                            "cover": video.get("cover", {}).get("url_list", [""])[0],
                            "music_title": music.get("title", ""),
                        }
                        log.info("[mobile API] OK для %s", video_id)
                        return meta, play_url
                except Exception as e:
                    log.debug("[mobile API] endpoint failed: %s", e)
    except Exception as exc:
        log.warning("[mobile API] ошибка: %s", exc)
    return None, None


async def fetch_tikwm(session: aiohttp.ClientSession, url: str) -> tuple[dict | None, str | None]:
    """Возвращает (meta, video_url) или (None, None)."""
    try:
        async with session.post(
            "https://api.tikwm.com/api/",
            data={"url": url, "hd": 1},
            headers={"User-Agent": "Mozilla/5.0"},
            timeout=aiohttp.ClientTimeout(total=15),
        ) as resp:
            if resp.status != 200:
                return None, None
            data = await resp.json()
            if data.get("code") == 0 and data.get("data"):
                d = data["data"]
                video_url = d.get("hdplay") or d.get("play") or ""
                meta = {
                    "title": d.get("title", "TikTok Video"),
                    "author": d.get("author", {}).get("unique_id", ""),
                    "likes": d.get("digg_count", 0),
                    "comments": d.get("comment_count", 0),
                    "shares": d.get("share_count", 0),
                    "views": d.get("play_count", 0),
                    "duration": d.get("duration", 0),
                    "cover": d.get("cover", ""),
                    "music_title": d.get("music_info", {}).get("title", ""),
                }
                return meta, video_url
    except Exception as exc:
        log.warning("tikwm error: %s", exc)
    return None, None


async def search_tiktok_videos(query: str, count: int = 1) -> list[dict]:
    """
    Поиск видео в TikTok через tikwm.com.
    Возвращает список словарей meta (с добавленным direct_url).
    """
    try:
        async with aiohttp.ClientSession() as session:
            async with session.post(
                "https://tikwm.com/api/feed/search",
                data={"keywords": query, "count": count, "cursor": 0},
                headers={"User-Agent": "Mozilla/5.0"},
                timeout=aiohttp.ClientTimeout(total=15),
            ) as r:
                if r.status == 200:
                    data = await r.json()
                    if data.get("code") == 0 and data.get("data") and "videos" in data["data"]:
                        results = []
                        for item in data["data"]["videos"]:
                            meta = {
                                "title": item.get("title", "TikTok Video"),
                                "author": item.get("author", {}).get("unique_id", ""),
                                "likes": item.get("digg_count", 0),
                                "comments": item.get("comment_count", 0),
                                "shares": item.get("share_count", 0),
                                "views": item.get("play_count", 0),
                                "duration": item.get("duration", 0),
                                "cover": item.get("cover", ""),
                                "music_title": item.get("music_info", {}).get("title", ""),
                                "direct_url": item.get("play", ""),
                            }
                            video_id = item.get("video_id", "")
                            meta["original_url"] = f"https://www.tiktok.com/@{meta['author']}/video/{video_id}" if video_id and meta['author'] else ""
                            results.append(meta)
                        return results
    except Exception as exc:
        log.warning("search_tiktok_videos error: %s", exc)
    return []


async def download_from_url(dl_url: str) -> bytes | None:
    """Скачать байты по прямой ссылке."""
    try:
        async with aiohttp.ClientSession() as session:
            async with session.get(
                dl_url,
                headers={"User-Agent": "Mozilla/5.0", "Referer": "https://www.tiktok.com/"},
                timeout=aiohttp.ClientTimeout(total=60),
                allow_redirects=True,
            ) as r:
                if r.status == 200:
                    return await r.read()
    except Exception as exc:
        log.warning("download_from_url error: %s", exc)
    return None


# ──────────────────────────────────────────
#  Главный pipeline
# ──────────────────────────────────────────
async def get_tiktok(url: str) -> tuple[dict | None, bytes | None]:
    """
    Возвращает (meta, video_bytes).
    meta  – словарь с title/author/likes/…
    video_bytes – MP4 файл без водяного знака
    """
    loop = asyncio.get_event_loop()

    # ── 1. yt-dlp: один вызов = extract + download ──
    log.info("[1] yt-dlp fetch…")
    meta, video_bytes = await loop.run_in_executor(_executor, _ytdlp_fetch, url)
    if meta and video_bytes:
        log.info("[1] yt-dlp OK (%d MB)", len(video_bytes) // 1024 // 1024)
        return meta, video_bytes
    if meta:
        log.warning("[1] yt-dlp: мета есть, файл пустой")

    # ── 2. tikwm.com ──
    log.info("[2] tikwm fallback…")
    async with aiohttp.ClientSession() as session:
        tikwm_meta, video_url = await fetch_tikwm(session, url)
        if tikwm_meta and video_url:
            video_bytes = await download_from_url(video_url)
            if video_bytes:
                log.info("[2] tikwm OK")
                return tikwm_meta, video_bytes
            else:
                # Вернём хотя бы мету + ссылку
                tikwm_meta["direct_url"] = video_url
                return tikwm_meta, None

    # ── 3. Если мета от yt-dlp есть, вернём без файла ──
    if meta:
        return meta, None

    log.error("[!] Все методы не сработали для: %s", url)
    return None, None


# ──────────────────────────────────────────
#  Embed builder
# ──────────────────────────────────────────
def build_embed(info: dict, url: str) -> discord.Embed:
    embed = discord.Embed(
        title=info.get("title", "TikTok Video")[:256],
        url=url,
        color=0xFF0050,
        timestamp=datetime.now(timezone.utc),
    )
    author = info.get("author", "")
    if author:
        embed.set_author(name=f"@{author}")

    def fmt(n):
        try:
            n = int(n)
            if n >= 1_000_000:
                return f"{n/1_000_000:.1f}M"
            if n >= 1_000:
                return f"{n/1_000:.1f}K"
            return str(n)
        except Exception:
            return str(n)

    for name, val, inline in [
        ("❤️ Лайки",      fmt(info.get("likes", 0)),    True),
        ("💬 Комменты",   fmt(info.get("comments", 0)), True),
        ("📤 Репосты",    fmt(info.get("shares", 0)),   True),
        ("👀 Просмотры",  fmt(info.get("views", 0)),    True),
        ("⏱️ Длина",      f"{info.get('duration', 0)}с", True),
    ]:
        embed.add_field(name=name, value=val, inline=inline)

    if info.get("music_title"):
        embed.add_field(name="🎵 Музыка", value=info["music_title"][:100], inline=False)

    if info.get("cover"):
        embed.set_thumbnail(url=info["cover"])

    embed.set_footer(text="TikTok Downloader • без водяного знака")
    return embed


# ──────────────────────────────────────────
#  Core send logic
# ──────────────────────────────────────────
async def process_tiktok(ctx_or_interaction, url: str, is_interaction: bool = False):
    async def send(**kwargs):
        if is_interaction:
            await ctx_or_interaction.followup.send(**kwargs)
        else:
            await ctx_or_interaction.send(**kwargs)

    # Один вызов — и мета, и файл
    meta, video_bytes = await get_tiktok(url)

    if not meta:
        await send(content="❌ Ошибка: Не удалось получить видео. Попробуй позже или проверь ссылку.")
        return

    max_bytes = MAX_FILE_SIZE_MB * 1024 * 1024

    if video_bytes and len(video_bytes) <= max_bytes:
        file = discord.File(
            io.BytesIO(video_bytes),
            filename=f"tiktok_{meta.get('author', 'video')}.mp4",
        )
        await send(file=file)
    elif video_bytes:
        # Есть байты но слишком большой
        dl_url = meta.get("direct_url", "")
        msg = f"⚠️ Файл слишком большой: {len(video_bytes)/1024/1024:.1f}MB (лимит {MAX_FILE_SIZE_MB}MB)"
        if dl_url:
            msg += f"\n📎 [Скачать напрямую]({dl_url})"
        await send(content=msg)
    else:
        # Нет байт — только ссылка
        dl_url = meta.get("direct_url", "")
        if dl_url:
            await send(content=f"📎 [Прямая ссылка на скачивание]({dl_url})")
        else:
            await send(content="❌ Ошибка: Нет ссылки на видео.")


# ──────────────────────────────────────────
#  Events
# ──────────────────────────────────────────
@bot.event
async def on_ready():
    log.info("✅ Бот запущен как %s (ID: %s)", bot.user, bot.user.id)
    await bot.change_presence(
        activity=discord.Activity(type=discord.ActivityType.watching, name="TikTok видео 🎵")
    )
    try:
        synced = await bot.tree.sync()
        log.info("Синхронизировано %d slash-команд", len(synced))
    except Exception as e:
        log.error("Ошибка синхронизации: %s", e)


@bot.event
async def on_message(message: discord.Message):
    if message.author.bot:
        return
    match = TIKTOK_PATTERN.search(message.content)
    if match:
        url = match.group(0)
        if not url.startswith("http"):
            url = "https://" + url
        log.info("Авто-ссылка от %s: %s", message.author, url)
        try:
            await message.add_reaction("⏳")
        except Exception:
            pass
        await process_tiktok(message, url, is_interaction=False)
        try:
            await message.remove_reaction("⏳", bot.user)
            await message.add_reaction("✅")
        except Exception:
            pass
    await bot.process_commands(message)


@bot.event
async def on_command_error(ctx, error):
    if isinstance(error, commands.CommandNotFound):
        return
    if isinstance(error, commands.MissingRequiredArgument):
        await ctx.send(embed=discord.Embed(
            title="⚠️ Не хватает аргументов",
            description=f"Использование: `{PREFIX}tt <ссылка>`",
            color=0xFFA500,
        ))
    else:
        log.error("Ошибка: %s", error)


# ──────────────────────────────────────────
#  Slash commands – User-Installable App
# ──────────────────────────────────────────
@bot.tree.command(name="tt", description="Скачать TikTok видео без водяного знака")
@app_commands.allowed_installs(guilds=True, users=True)
@app_commands.allowed_contexts(guilds=True, dms=True, private_channels=True)
@app_commands.describe(url="Ссылка на TikTok видео")
async def slash_tt(interaction: discord.Interaction, url: str):
    await interaction.response.defer(thinking=True)
    if not TIKTOK_PATTERN.search(url):
        await interaction.followup.send(embed=discord.Embed(
            title="❌ Неверная ссылка",
            description="Отправь корректную ссылку на TikTok.",
            color=0xFF0050,
        ), ephemeral=True)
        return
    await process_tiktok(interaction, url, is_interaction=True)


@bot.tree.command(name="info", description="Показать информацию о TikTok видео")
@app_commands.allowed_installs(guilds=True, users=True)
@app_commands.allowed_contexts(guilds=True, dms=True, private_channels=True)
@app_commands.describe(url="Ссылка на TikTok видео")
async def slash_info(interaction: discord.Interaction, url: str):
    await interaction.response.defer(thinking=True)
    meta, _ = await get_tiktok(url)
    if not meta:
        await interaction.followup.send("❌ Не удалось получить информацию.", ephemeral=True)
        return
    embed = build_embed(meta, url)
    embed.title = "ℹ️ " + embed.title
    dl_url = meta.get("direct_url", "")
    if dl_url:
        embed.add_field(name="📥 Скачать", value=f"[Нажми здесь]({dl_url})", inline=False)
    await interaction.followup.send(embed=embed)


@bot.tree.command(name="help", description="Показать справку по боту")
@app_commands.allowed_installs(guilds=True, users=True)
@app_commands.allowed_contexts(guilds=True, dms=True, private_channels=True)
async def slash_help(interaction: discord.Interaction):
    await interaction.response.defer(thinking=True, ephemeral=True)
    embed = discord.Embed(
        title="🎵 TikTok Downloader",
        description="Скачиваю TikTok видео **без водяного знака**!\n"
                    "Работает в ЛС, серверах и группах.",
        color=0xFF0050,
    )
    embed.add_field(name="</tt:0>  `/tt <ссылка>`", value="📹 Скачать видео", inline=False)
    embed.add_field(name="</info:0>  `/info <ссылка>`", value="ℹ️ Инфо о видео", inline=False)
    embed.add_field(name="</ts:0>  `/ts <запрос>`", value="🔍 Поиск видео (по хештегу/слову)", inline=False)
    embed.add_field(name="🔗 Авто", value="Кинь ссылку в чат — бот сам скачает!", inline=False)
    embed.set_footer(text="Powered by yt-dlp • Без водяного знака")
    await interaction.followup.send(embed=embed, ephemeral=True)


@bot.tree.command(name="ts", description="Поиск TikTok видео по хештегу или ключевому слову")
@app_commands.allowed_installs(guilds=True, users=True)
@app_commands.allowed_contexts(guilds=True, dms=True, private_channels=True)
@app_commands.describe(query="Что искать? (например: #rezero или смешные коты)", count="Количество видео (1-4, по умолчанию 4)")
async def slash_ts(interaction: discord.Interaction, query: str, count: int = 4):
    await interaction.response.defer(thinking=True)
    count = min(max(1, count), 4)
    results = await search_tiktok_videos(query, count=count)
    
    if not results:
        await interaction.followup.send(content=f"❌ По запросу `{query}` ничего не найдено.", ephemeral=True)
        return

    files = []
    messages = []
    max_bytes = MAX_FILE_SIZE_MB * 1024 * 1024

    async def prepare_video(meta, idx):
        dl_url = meta.get("direct_url", "")
        
        video_bytes = None
        if dl_url:
            video_bytes = await download_from_url(dl_url)
            
        if video_bytes and len(video_bytes) <= max_bytes:
            file = discord.File(
                io.BytesIO(video_bytes),
                filename=f"tiktok_search_{idx}_{meta.get('author', 'video')}.mp4",
            )
            return file, None
        elif video_bytes:
            return None, f"**{idx}.** ⚠️ Файл слишком большой: {len(video_bytes)/1024/1024:.1f}MB" + (f"\n📎 [Скачать напрямую]({dl_url})" if dl_url else "")
        else:
            if dl_url:
                return None, f"**{idx}.** 📎 [Прямая ссылка на скачивание]({dl_url})"
            return None, None

    # Скачиваем параллельно для скорости
    tasks = [prepare_video(res, i + 1) for i, res in enumerate(results)]
    prepared = await asyncio.gather(*tasks)

    for file, msg in prepared:
        if file:
            files.append(file)
        if msg:
            messages.append(msg)

    content = "\n\n".join(messages) if messages else None

    try:
        if files or content:
            await interaction.followup.send(content=content, files=files)
        else:
            await interaction.followup.send(content="❌ Не удалось скачать видео.")
    except discord.errors.HTTPException as e:
        # Если файлы превысили общий лимит дискорда, отправим как ссылки
        log.error("Ошибка отправки файлов (возможно превышен общий лимит): %s", e)
        await interaction.followup.send(content="⚠️ Файлы слишком большие для одного сообщения. Отправка видео не удалась.")


# ──────────────────────────────────────────
#  Entry point
# ──────────────────────────────────────────
if __name__ == "__main__":
    if not BOT_TOKEN or BOT_TOKEN == "YOUR_BOT_TOKEN_HERE":
        log.warning("⚠️ Токен не задан в конфигурации!")
        # Запрашиваем токен в консоли и убираем лишние пробелы по краям
        BOT_TOKEN = input("🔑 Пожалуйста, вставьте токен вашего бота и нажмите Enter: ").strip()
        
        # Если пользователь ничего не ввел и нажал Enter
        if not BOT_TOKEN:
            log.critical("❌ Токен не был введен. Завершение работы.")
            raise SystemExit(1)
            
    bot.run(BOT_TOKEN, log_handler=None)
