import asyncio, contextvars, copy, datetime, shlex, signal, sqlite3, time, xml.etree.ElementTree as ET, html, itertools, json, logging, os, re, shutil, tempfile, urllib.parse, urllib.request

loop = asyncio.new_event_loop()
asyncio.set_event_loop(loop)

from pyrogram import Client, filters, idle, utils
from pyrogram.enums import ParseMode
from pyrogram.types import BotCommand, InlineKeyboardButton as Btn, InlineKeyboardMarkup as Kb, ReplyKeyboardMarkup, ReplyKeyboardRemove, InlineQueryResultArticle, InputTextMessageContent

utils.MIN_CHANNEL_ID = -1009999999999  # allow newer channel IDs

OWNER = int(os.environ["USER_ID"])
DUMP = int(os.environ["DUMP_ID"])
app = Client("filebot", api_id=int(os.environ["API_ID"]), api_hash=os.environ["API_HASH"],
             bot_token=os.environ["BOT_TOKEN"], parse_mode=ParseMode.HTML)
mine = filters.private & filters.user(OWNER)
TG_LINK = re.compile(r"https://t\.me/(c/)?([\w]+)/(?:\d+/)?(\d+)")

CONF = os.environ.get("RCLONE_CONFIG", "/content/rclone.conf")
PASS = os.environ.get("CONF_PASS")
CID, CSEC = os.environ.get("GD_CLIENT_ID"), os.environ.get("GD_CLIENT_SECRET")
BACKUP = "gdrive:CloudsCourier/rclone.enc"
REDIRECT = "http://localhost:53682/"
NAME = re.compile(r"[A-Za-z0-9_]{1,20}")
waiting = {}  # chat id -> name of the Drive account being added

TORRENT = os.environ.get("ENABLE_TORRENT") == "1"  # leave off on Colab
TORZNAB, TKEY = os.environ.get("TORZNAB_URL"), os.environ.get("TORZNAB_KEY", "")
TORRENT_OFF = "Torrents are off. Colab restricts them, so turn them on only on your own server (ENABLE_TORRENT=1)."
SITES = ("youtube.com", "www.youtube.com", "m.youtube.com", "youtu.be", "vimeo.com", "www.vimeo.com")
cur = contextvars.ContextVar("tid")
MAX_TASKS = int(os.environ.get("MAX_TASKS", "2"))
RETRIES = int(os.environ.get("RETRIES", "1"))
BW = os.environ.get("BWLIMIT")  # for example 10M
LOGFILE = os.environ.get("LOG_FILE", "/content/bot.log" if os.path.isdir("/content") else "bot.log")
logging.basicConfig(level=logging.WARNING, format="%(asctime)s %(levelname)s %(message)s",
                    handlers=[logging.FileHandler(LOGFILE), logging.StreamHandler()])
log = logging.getLogger("bot")
log.setLevel(logging.INFO)
hb = logging.getLogger("hb")  # quiet breadcrumbs: written to the log file only
hb.setLevel(logging.INFO)
hb.propagate = False
hb.addHandler(next(h for h in logging.getLogger().handlers if isinstance(h, logging.FileHandler)))
LOW = ["nice", "-n", "10"] if shutil.which("nice") else []  # keeps the notebook responsive during heavy work
SAFE_FLAGS = ["--transfers", "2", "--checkers", "4", "--buffer-size", "8M"]
STARTED = time.time()
STATE_FILE = os.environ.get("STATE_FILE", "/content/state.json" if os.path.isdir("/content") else "state.json")
DEFAULT_SETTINGS = {"n_start": False, "n_done": True, "n_fail": True, "n_warn": True,
                    "retries": RETRIES, "conc": MAX_TASKS, "auto_del": False, "bw": "", "safe": True}


def load_state():
    d = {"names": {}, "emails": {}, "recent": [], "history": [], "stats": {"tasks": 0, "bytes": 0},
         "last": None, "search_sel": None, "rules": [], "rule_seq": 0, "my_presets": {}, "enc_default": "Balanced", "settings": dict(DEFAULT_SETTINGS)}
    try:
        saved = json.load(open(STATE_FILE))
        d.update({k: v for k, v in saved.items() if k != "settings"})
        d["settings"].update(saved.get("settings", {}))
    except Exception:
        pass
    return d


state = load_state()
_kick = None


async def _backup_later():
    await asyncio.sleep(10)
    try:
        await backup()
    except Exception as e:
        log.error("state backup failed: %s", str(e)[-150:])


def save_state():
    global _kick
    with open(STATE_FILE, "w") as f:
        json.dump(state, f)
    if PASS:
        if _kick:
            _kick.cancel()
        _kick = asyncio.create_task(_backup_later())

COOKIES = os.environ.get("COOKIES_FILE", "/content/cookies.txt")
CODECS = {"avc1": ("H.264", "^=avc1"), "vp9": ("VP9", "~='^(vp09|vp9)'"), "av01": ("AV1", "^=av01")}


def cookie_args():
    return ["--cookies", COOKIES] if os.path.exists(COOKIES) else []


def family(v):
    v = v or ""
    return "avc1" if v.startswith(("avc1", "h264")) else "vp9" if v.startswith(("vp09", "vp9")) \
        else "av01" if v.startswith("av01") else None

ids = itertools.count(1)
queue = asyncio.Queue()
tasks = {}    # id -> {"name", "state", "job"}
pending = {}  # menu message id -> source
deletes = {}  # menu message id -> cloud path


def track(p, add=True):
    t = tasks.get(cur.get(None))
    if t is not None:
        (t.setdefault("pids", set()).add if add else t.setdefault("pids", set()).discard)(p.pid)


async def run(*cmd, cwd=None):
    p = await asyncio.create_subprocess_exec(
        *LOW, *cmd, stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.STDOUT,
        stdin=asyncio.subprocess.DEVNULL, cwd=cwd)
    track(p)
    try:
        out = (await p.communicate())[0].decode(errors="replace")
    finally:
        track(p, False)
        if p.returncode is None:
            p.kill()
    if p.returncode:
        raise RuntimeError(out[-800:])
    return out


def split(path):
    """'r:a/b.txt' -> ('r:a/', 'b.txt')"""
    name = re.split(r"[:/]", path)[-1]
    if ":" not in path or path.startswith("-") or not name:
        raise IndexError
    return path[:-len(name)], name


def jparse(out):
    """Read JSON from command output that may start with warning lines."""
    if "{" not in out:
        raise RuntimeError(out.strip()[-400:] or "No data returned")
    return json.JSONDecoder().raw_decode(out[out.index("{"):])[0]


def human(n):
    for u in ("B", "KB", "MB", "GB"):
        if n < 1024 or u == "GB":
            return f"{n:.1f} {u}"
        n /= 1024


def esc(x):
    return html.escape(str(x), quote=False)


def plain(x):
    return re.sub(r"<[^>]+>", "", html.unescape(str(x)))


def bar(pct, width=10):
    n = max(0, min(width, round(pct * width / 100)))
    return "▰" * n + "▱" * (width - n)


DIV = "━━━━━━━━━━━━━━"
ICONS = (("🎬", (".mp4", ".mkv", ".avi", ".mov", ".webm", ".m4v", ".flv", ".ts")),
         ("🎵", (".mp3", ".m4a", ".flac", ".wav", ".ogg", ".opus", ".aac")),
         ("🖼", (".jpg", ".jpeg", ".png", ".gif", ".webp", ".bmp", ".heic")),
         ("📕", (".pdf",)), ("📦", (".zip", ".rar", ".7z", ".tar", ".gz", ".tgz", ".bz2", ".xz")),
         ("📝", (".doc", ".docx", ".txt", ".md", ".odt", ".rtf")), ("📊", (".xls", ".xlsx", ".csv", ".ods")),
         ("💻", (".py", ".js", ".html", ".css", ".json", ".ipynb", ".sh")))


def icon_for(name):
    n = str(name).lower()
    return next((i for i, exts in ICONS if n.endswith(exts)), "📄")


RULES = [("over 2 gb", None), ("directory not found", "I couldn't find that folder or file. Check the name and try again."),
         ("object not found", "I couldn't find that folder or file. Check the name and try again."),
         ("sign in to confirm", "YouTube thinks this server is a bot and refused. Try again later."),
         ("account authentication is required", "That site needs a login before it allows this download."),
         ("403", "The site refused the request (blocked). Try again later."),
         ("quota", "The destination has no space left."), ("no space left", "The server disk is full."),
         ("wrong password", "That password didn't work."), ("data error", "That password didn't work, or the archive is damaged."),
         ("timed out", "That took too long and was stopped."),
         ("all destinations failed", "Nothing could be delivered. See the lines above.")]


def friendly(e):
    s, low = str(e).strip(), str(e).lower()
    for key, text in RULES:
        if key in low:
            return esc(text or s[-150:])
    return "Something went wrong.\n<code>" + esc(s[-200:]) + "</code>"


def describe(src):
    k, v = src[0], src[1]
    if k == "held":
        return "📥 Downloaded file (kept for testing)"
    if k == "msg":
        med = v.document or v.video or v.audio or v.voice or v.animation or v.photo
        name = getattr(med, "file_name", None) or ("photo" if v.photo else "file")
        size = getattr(med, "file_size", None)
        return f"{icon_for(name)} {name}" + (f" · {human(size)}" if size else "")
    if k == "url":
        return "🔗 " + (urllib.parse.urlparse(v).hostname or "link")
    if k == "urls":
        return f"🔗 {len(v)} links"
    if k == "cloud":
        return "☁️ " + v
    if k == "yt":
        return "🎬 Video"
    return "🧲 Torrent"


def yt_line(t):
    m = re.search(r"(\d+(?:\.\d+)?)%\s+of\s+~?\s*(\S+)(?:\s+at\s+(\S+))?(?:\s+ETA\s+(\S+))?", t)
    if not m:
        return f"<code>{esc(t[10:].strip()[:90])}</code>"
    tail = f"📦 {esc(m.group(2))}" + (f"\n⚡ {esc(m.group(3))}" if m.group(3) else "") + (f" · ⏳ {esc(m.group(4))} left" if m.group(4) else "")
    return prog_block("⬇️ <b>Downloading video</b>", int(float(m.group(1))), tail=tail)


def prog_block(head, pct, done=None, total=None, speed=None, eta=None, tail=""):
    lines = [head, f"{bar(pct)} <b>{pct}%</b>"]
    if done is not None and total:
        lines.append(f"📦 {human(done)} of {human(total)}")
    bits = ([f"⚡ {human(speed)}/s"] if speed else []) + ([f"⏳ {dur(eta)} left"] if eta else [])
    if bits:
        lines.append(" · ".join(bits))
    if tail:
        lines.append(tail)
    return "\n".join(lines)


def progress_text(st, head="⬇️ <b>Working</b>"):
    done, total = st.get("bytes", 0), st["totalBytes"]
    name = (st.get("transferring") or [{}])[0].get("name")
    tail = (f"📄 <code>{esc(name)}</code>\n" if name else "") + f"🗂 {st.get('transfers', 0)} of {st.get('totalTransfers', 0)} files"
    return prog_block(head, done * 100 // total, done, total, st.get("speed"), st.get("eta"), tail)


class Status:
    """Shows progress on the task card, edited in place at most every 3 seconds."""
    def __init__(self, msg, title, head="⬇️ <b>Working</b>"):
        self.msg, self.title, self.sent, self.m, self.head = msg, title, 0, None, head

    async def set(self, text, force=False):
        if not force and time.time() - self.sent < 3:
            return
        self.sent = time.time()
        tid = cur.get(None)
        t = tasks.get(tid)
        try:
            if t and t.get("card"):
                await t["card"].edit(card_text(tid, t, text), reply_markup=task_kb(tid, t))
            elif self.m:
                await self.m.edit(f"{self.title}\n{text}")
            else:
                self.m = await self.msg.reply(f"{self.title}\n{text}")
        except Exception:
            pass


def set_result(text):
    t = tasks.get(cur.get(None))
    if t is not None:
        t["result"] = text


async def rclone(sub, *paths, status=None, flags=()):
    p = await asyncio.create_subprocess_exec(
        *LOW, "rclone", sub, "--use-json-log", "--stats", "3s", *flags, *(SAFE_FLAGS if state["settings"]["safe"] else []),
        *(["--bwlimit", state["settings"]["bw"] or BW] if (state["settings"]["bw"] or BW) else []), "--", *paths,
        stdout=asyncio.subprocess.DEVNULL, stderr=asyncio.subprocess.PIPE)
    errors = []
    track(p)
    try:
        async for line in p.stderr:
            try:
                o = json.loads(line)
            except ValueError:
                errors.append(line.decode(errors="replace"))
                continue
            st = o.get("stats")
            if st and status and st.get("totalBytes"):
                await status.set(progress_text(st, getattr(status, "head", "⬇️ <b>Working</b>")))
            elif o.get("level") in ("error", "critical"):
                errors.append(o.get("msg", ""))
        await p.wait()
    finally:
        track(p, False)
        if p.returncode is None:
            p.kill()
    if p.returncode:
        raise RuntimeError("\n".join(errors)[-800:] or "rclone failed")


async def aria(url, folder, status):
    p = await asyncio.create_subprocess_exec(
        *LOW, "aria2c", *(("-x4", "-s4") if state["settings"]["safe"] else ("-x8",)), "--summary-interval=2", "--show-console-readout=false", "--console-log-level=warn",
        "-d", folder, "--", url, stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.STDOUT,
        stdin=asyncio.subprocess.DEVNULL)
    track(p)
    out = []
    try:
        async for line in p.stdout:
            t = line.decode(errors="replace").strip()
            out.append(t)
            m = re.search(r"\[#\w+ ([\d.]+\w+)/([\d.]+\w+)\((\d+)%\).*?DL:([\d.]+\w+)(?: ETA:([\dhms]+))?", t)
            if m:
                await status.set(prog_block("⬇️ <b>Downloading</b>", int(m.group(3)),
                                            tail=f"📦 {m.group(1)} of {m.group(2)}\n⚡ {m.group(4)}/s" + (f" · ⏳ {m.group(5)} left" if m.group(5) else "")))
        await p.wait()
    finally:
        track(p, False)
        if p.returncode is None:
            p.kill()
    if p.returncode:
        raise RuntimeError("\n".join(out[-5:]))


async def ytdlp(url, folder, args, status):
    p = await asyncio.create_subprocess_exec(
        *LOW, "yt-dlp", "--newline", "--no-playlist", *cookie_args(), *args, "-o", f"{folder}/%(title).100s.%(ext)s", "--", url,
        stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.STDOUT)
    track(p)
    out = []
    try:
        async for line in p.stdout:
            t = line.decode(errors="replace").strip()
            out.append(t)
            if t.startswith("[download]") and "%" in t:
                await status.set(yt_line(t))
        await p.wait()
    finally:
        track(p, False)
        if p.returncode is None:
            p.kill()
    if p.returncode:
        raise RuntimeError("\n".join(out[-5:]))


def torznab(q):
    url = TORZNAB + "?" + urllib.parse.urlencode({"t": "search", "q": q, "apikey": TKEY})
    with urllib.request.urlopen(url, timeout=30) as r:
        root = ET.fromstring(r.read())
    ns = {"t": "http://torznab.com/schemas/2015/feed"}
    out = []
    for it in root.iter("item"):
        at = {a.get("name"): a.get("value") for a in it.findall("t:attr", ns)}
        enc = it.find("enclosure")
        link = at.get("magneturl") or (enc.get("url") if enc is not None else it.findtext("link"))
        out.append((it.findtext("title", ""), int(at.get("size") or 0), int(at.get("seeders") or 0), link))
    return sorted(out, key=lambda x: -x[2])[:8]


BACKUP_DIR = "gdrive:CloudsCourier/"


async def push_log():
    try:
        await run("rclone", "copyto", LOGFILE, BACKUP_DIR + "bot.log")
    except Exception:
        pass


async def backup():
    if not PASS:
        return "Not backed up: add the CONF_PASS secret"
    for local, name in ((CONF, "rclone.enc"), (STATE_FILE, "state.enc")):
        if os.path.exists(local):
            await run("openssl", "enc", "-aes-256-cbc", "-pbkdf2", "-salt", "-pass", "env:CONF_PASS",
                      "-in", local, "-out", "/tmp/b.enc")
            await run("rclone", "copyto", "/tmp/b.enc", BACKUP_DIR + name)
    return "Backup saved (encrypted)"


async def restore():
    if not PASS:
        return
    for local, name in ((CONF, "rclone.enc"), (STATE_FILE, "state.enc")):
        try:
            await run("rclone", "copyto", BACKUP_DIR + name, "/tmp/r.enc")
            await run("openssl", "enc", "-d", "-aes-256-cbc", "-pbkdf2", "-pass", "env:CONF_PASS",
                      "-in", "/tmp/r.enc", "-out", "/tmp/r.dec")
            shutil.copy("/tmp/r.dec", local)
            print("Restored", name)
        except Exception as e:
            print(f"ℹ️ No saved backup found for {name} yet")
    state.clear()
    state.update(load_state())


def exchange(code):
    data = urllib.parse.urlencode({"code": code, "client_id": CID, "client_secret": CSEC,
                                   "redirect_uri": REDIRECT, "grant_type": "authorization_code"}).encode()
    with urllib.request.urlopen("https://oauth2.googleapis.com/token", data, timeout=30) as r:
        t = json.load(r)
    exp = datetime.datetime.now(datetime.timezone.utc) + datetime.timedelta(seconds=t["expires_in"])
    token = json.dumps({"access_token": t["access_token"], "token_type": "Bearer",
                        "refresh_token": t["refresh_token"], "expiry": exp.strftime("%Y-%m-%dT%H:%M:%SZ")})
    email = ""
    try:
        req = urllib.request.Request("https://www.googleapis.com/oauth2/v3/userinfo",
                                     headers={"Authorization": "Bearer " + t["access_token"]})
        with urllib.request.urlopen(req, timeout=15) as r:
            email = json.load(r).get("email", "")
    except Exception:
        pass
    return token, email


async def fetch(source, folder, status):
    kind, value, *extra = source
    if kind == "url":
        await status.set("Downloading...", True)
        await aria(value, folder, status)
    elif kind == "urls":
        for i, u in enumerate(value, 1):
            await status.set(f"Downloading link {i} of {len(value)}", True)
            await aria(u, folder, status)
    elif kind == "yt":
        await status.set("Downloading video...", True)
        await ytdlp(value, folder, extra[0] if extra else [], status)
    elif kind in ("torrent", "torrentmsg"):
        if not TORRENT:
            raise RuntimeError(TORRENT_OFF)
        src, tdir = value, None
        if kind == "torrentmsg":
            tdir = tempfile.mkdtemp()
            src = await app.download_media(value, file_name=tdir + "/")
        await status.set("Downloading torrent...", True)
        try:
            await run("aria2c", "--seed-time=0", "--bt-stop-timeout=900", "-d", folder, "--", src)
        finally:
            if tdir:
                shutil.rmtree(tdir, ignore_errors=True)
    elif kind == "cloud":
        info = jparse(await run("rclone", "lsjson", "--stat", "--", value))
        target = folder
        if info.get("IsDir"):
            target = os.path.join(folder, re.split(r"[:/]", value.rstrip("/"))[-1] or "root")
        status.head = "⬇️ <b>Downloading from cloud</b>"
        await rclone("copy", value, target, status=status)
    else:  # a Telegram message
        t_start = time.time()

        async def prog(c, t):
            sp = c / max(time.time() - t_start, 0.5)
            await status.set(prog_block("⬇️ <b>Downloading from Telegram</b>", c * 100 // t, c, t, sp, (t - c) / sp if sp else None))
        await app.download_media(value, file_name=folder + "/", progress=prog)


ARCH = (".zip", ".rar", ".7z", ".tar", ".gz", ".tgz", ".bz2", ".xz")
VID = (".mp4", ".mkv", ".avi", ".mov", ".webm", ".m4v", ".flv", ".ts")
AUD = (".mp3", ".m4a", ".flac", ".wav", ".ogg", ".opus", ".aac")


def files_in(folder):
    return sorted(os.path.join(r, f) for r, _, fs in os.walk(folder) for f in fs)


async def process(folder, ops, status):
    stats = []
    if ops["ex"]:
        for _ in range(3):
            found = [f for f in files_in(folder) if f.lower().endswith(ARCH)]
            if not found:
                break
            for p in found:
                await status.set(f"📦 Extracting {esc(os.path.basename(p))}", True)
                await run("7z", "x", "-y", f"-o{os.path.splitext(p)[0]}", f"-p{ops['pw'] or ''}", "--", p)
                os.remove(p)
    if ops["enc"] and not ops["mp3"]:
        await encode_all(folder, ops["enc"], status, stats)
    if ops["cv"] and not ops["mp3"] and not ops["enc"]:
        vids = [f for f in files_in(folder) if f.lower().endswith(VID)]
        for i, p in enumerate(vids, 1):
            await status.set(f"🗜 Compressing {i}/{len(vids)}: {esc(os.path.basename(p))}", True)
            tmp = os.path.splitext(p)[0] + ".c.mp4"
            await run("ffmpeg", "-y", "-i", p, "-c:v", "libx264", "-crf", "28", "-preset", "veryfast",
                      "-c:a", "aac", "-b:a", "128k", tmp)
            os.remove(p)
            os.rename(tmp, os.path.splitext(p)[0] + ".mp4")
    if ops["mp3"]:
        for p in [f for f in files_in(folder) if f.lower().endswith(VID + AUD)]:
            out = os.path.splitext(p)[0] + ".mp3"
            if out != p:
                await status.set(f"🎵 Converting {esc(os.path.basename(p))}", True)
                await run("ffmpeg", "-y", "-i", p, "-vn", "-c:a", "libmp3lame", "-q:a", "2", out)
                os.remove(p)
    if ops["ar"]:
        await status.set("📚 Creating zip...", True)
        tmp = tempfile.mkdtemp()
        z = os.path.join(tmp, "files.zip")
        enc = ["-mem=AES256", f"-p{ops['pw']}"] if ops["pw"] else []
        await run("7z", "a", "-tzip", *enc, z, ".", cwd=folder)
        for n in os.listdir(folder):
            q = os.path.join(folder, n)
            shutil.rmtree(q) if os.path.isdir(q) else os.remove(q)
        shutil.move(z, folder)
        shutil.rmtree(tmp, ignore_errors=True)
    if ops["sp"]:
        for p in [f for f in files_in(folder) if os.path.getsize(f) > 1_900_000_000]:
            await status.set(f"✂️ Splitting {esc(os.path.basename(p))}", True)
            await run("split", "-b", "1900m", "-d", "-a", "3", p, p + ".part")
            os.remove(p)
    return stats


async def probe(path):
    try:
        d = jparse(await run("ffprobe", "-v", "quiet", "-print_format", "json", "-show_streams", "-show_format", path))
        v = next((s for s in d["streams"] if s.get("codec_type") == "video"), {})
        return int(float(d["format"].get("duration", 0))), v.get("width", 0), v.get("height", 0)
    except Exception:
        return 0, 0, 0


async def thumb(path, tmp):
    out = os.path.join(tmp, os.path.basename(path) + ".jpg")
    try:
        await run("ffmpeg", "-y", "-ss", "1", "-i", path, "-frames:v", "1", "-vf", "scale=320:-2", out)
        return out if os.path.exists(out) else None
    except Exception:
        return None


async def deliver(folder, dest, status, ops):
    files = files_in(folder)
    if not files:
        raise RuntimeError("Nothing was downloaded")
    if dest not in ("tg", "me"):
        status.head = f"⬆️ <b>Uploading to {esc(label(dest))}</b>"
        await rclone("copy", folder, dest, status=status)
        await rclone("check", folder, dest, flags=("--size-only", "--one-way"))
        return " · verified"
    tmp = tempfile.mkdtemp()
    target = DUMP if dest == "tg" else OWNER
    try:
        for i, path in enumerate(files, 1):
            if os.path.getsize(path) > 2_000_000_000:
                raise RuntimeError(f"Over 2 GB: {os.path.basename(path)}. Turn on ✂️ Split in Options")
            rel = os.path.relpath(path, folder)
            caption = ops.get("cap") or (rel if os.sep in rel else None)

            t_file = time.time()

            async def prog(c, t, i=i, rel=rel, t_file=t_file):
                sp = c / max(time.time() - t_file, 0.5)
                await status.set(prog_block(f"⬆️ <b>Uploading to {esc(label(dest))}</b>", c * 100 // t, c, t, sp, (t - c) / sp if sp else None,
                                            f"📄 <code>{esc(rel)}</code>\n🗂 File {i} of {len(files)}"))
            if path.lower().endswith(".mp4"):
                dur, w, h = await probe(path)
                await app.send_video(target, path, caption=caption, duration=dur, width=w, height=h,
                                     thumb=await thumb(path, tmp), supports_streaming=True, progress=prog)
            else:
                await app.send_document(target, path, caption=caption, progress=prog)
    finally:
        shutil.rmtree(tmp, ignore_errors=True)
    return ""


def dur(s):
    s = int(s)
    return f"{s // 3600}h {s % 3600 // 60}m" if s >= 3600 else f"{s // 60}m {s % 60}s" if s >= 60 else f"{s}s"


async def transfer(source, dests, msg, ops):
    held = source[0] == "held"
    folder = HOLD.pop(source[1])["folder"] if held else tempfile.mkdtemp()
    keep = False
    t0 = time.time()
    try:
        status = Status(msg, "Transfer")
        tk = tasks.get(cur.get(None))
        test = bool(ops.get("enc") and ops["enc"].get("test"))
        has_steps = any(ops[k] for k in ("ex", "enc", "cv", "mp3", "ar", "sp"))
        if tk is not None:
            tk["stages"] = ["get"] + (["process"] if has_steps and not test else []) + (["test"] if test else ["deliver"])
            tk["stage"] = "get"
            tk["dests"] = [[label(d), "wait"] for d in dests]
            if test:
                tk["hold_info"] = {"ops": copy.deepcopy(ops), "dests": list(dests)}
        if not held:
            await fetch(source, folder, status)
        t1 = time.time()
        if test:
            if await run_test(folder, ops, status, tk):
                keep = True
                return
            ops = {**ops, "enc": {**ops["enc"], "test": False}}  # nothing to sample, so just do the job
            if tk is not None:
                tk["stages"] = ["get"] + (["process"] if has_steps else []) + ["deliver"]
        if tk is not None and has_steps:
            tk["stage"] = "process"
        enc_stats = await process(folder, ops, status)
        t2 = time.time()
        if tk is not None:
            tk["stage"] = "deliver"
        files = files_in(folder)
        size = sum(os.path.getsize(f) for f in files)
        if tk is not None:
            tk["bytes"] = size
        rows, all_ok = [], True
        for n_, d in enumerate(dests):
            s0 = time.time()
            if tk is not None:
                tk["dests"][n_][1] = "now"
                await refresh(cur.get(None), f"⬆️ <b>Delivering to {esc(label(d))}</b>\n🗂 Destination {n_ + 1} of {len(dests)}")
            try:
                extra = await deliver(folder, d, status, ops)
                rows.append(f"✅ <b>{esc(label(d))}</b> · {dur(time.time() - s0)}{extra}")
                if tk is not None:
                    tk["dests"][n_][1] = "ok"
            except Exception as e:
                all_ok = False
                rows.append(f"❌ <b>{esc(label(d))}</b> · {friendly(e)}")
                if tk is not None:
                    tk["dests"][n_][1] = "fail"
        t3 = time.time()
        if ops["del"] and source[0] == "cloud":
            if not all_ok:
                rows.append("ℹ️ Source kept because a destination failed")
            else:
                try:
                    info = jparse(await run("rclone", "lsjson", "--stat", "--", source[1]))
                    if info.get("IsDir"):
                        rows.append("ℹ️ Source kept (folders are never auto-deleted)")
                    else:
                        await run("rclone", "deletefile", "--", source[1])
                        rows.append("🗑 Source deleted")
                except Exception as e:
                    rows.append(f"ℹ️ Source not deleted · {friendly(e)}")
        steps = [n for k, n in (("ex", "Extract"), ("enc", "Encode"), ("cv", "Compress"), ("mp3", "MP3"), ("ar", "Zip"), ("sp", "Split")) if ops[k]]
        enc_line = []
        if enc_stats:
            b_, a_ = sum(x["before"] for x in enc_stats), sum(x["after"] for x in enc_stats)
            cnt = lambda k, v: sum(1 for x in enc_stats if x[k] == v)
            kept, fit = sum(1 for x in enc_stats if x["kept"]), sum(1 for x in enc_stats if x.get("skipped"))
            enc_line = [(f"🎞 {len(enc_stats)} video(s): {human(b_)} → {human(a_)} ({(a_ - b_) * 100 // b_:+d}%)" if b_ else f"🎞 {len(enc_stats)} video(s)"),
                        f"   ↳ video {cnt('v', 'encoded')} encoded · {cnt('v', 'copied')} copied · audio {cnt('a', 'encoded')} encoded · {cnt('a', 'copied')} copied"
                        + (f" · {kept} kept original (not smaller)" if kept else "") + (f" · {fit} already fit" if fit else "")]
        total = max(t3 - t0, 0.001)
        hm = lambda x: time.strftime("%H:%M", time.localtime(x))
        src_desc = (tk or {}).get("meta", {}).get("source") or "Downloaded file" if held else describe(source)
        report = [f"📥 <b>From</b> {esc(src_desc)}", *rows] + (["🛠 " + ", ".join(steps)] if steps else []) + enc_line + [
            f"📦 {len(files)} file(s) · {human(size)}",
            f"⏱ {dur(total)} · get {dur(t1 - t0)} · process {dur(t2 - t1)} · deliver {dur(t3 - t2)}",
            f"⚡ {human(size / total)}/s average · {hm(t0)} → {hm(t3)}"]
        set_result("\n".join(report))
        if not any(r.startswith("✅") for r in rows):
            raise RuntimeError("All destinations failed")
    finally:
        if not keep:
            shutil.rmtree(folder, ignore_errors=True)


STATE = {"queued": "Queued", "running": "Running", "paused": "Paused", "done": "Completed",
         "failed": "Failed", "cancelled": "Cancelled"}
gate = asyncio.Lock()


def busy():
    return sum(1 for x in tasks.values() if x["state"] in ("running", "paused"))


DST = {"wait": "⏳", "now": "🔄", "ok": "✅", "fail": "❌"}
STAGES = {"get": "⬇️ Get", "process": "🛠 Process", "test": "🧪 Test", "deliver": "⬆️ Deliver"}


def stage_line(t):
    order, now, out, seen = t.get("stages"), t.get("stage"), [], False
    for s_ in order or []:
        if s_ == now:
            seen = True
            out.append(f"🔄 {STAGES[s_]}")
        else:
            out.append(("⚪ " if seen else "✅ ") + STAGES[s_])
    return "🧭 " + " › ".join(out) if out else ""


def card_text(i, t, body=None):
    s_ = t["state"]
    live = s_ in ("running", "paused")
    elapsed = f" · ⏱ {dur(time.time() - t['started'])}" if live and t.get("started") else ""
    parts = [f"{ICON[s_]} <b>Task {i}</b> · {STATE[s_]}{elapsed}\n<code>{esc(t['name'])[:120]}</code>"]
    info = []
    if live and t.get("meta", {}).get("source"):
        info.append(f"📥 <b>From</b> {esc(t['meta']['source'])}")
    if live and t.get("dests"):
        info.append("📤 <b>To</b> " + " · ".join(f"{DST[x[1]]} {esc(x[0])}" for x in t["dests"]))
    if live and stage_line(t):
        info.append(stage_line(t))
    if info:
        parts.append("\n".join(info))
    if body:
        parts.append(body)
    if t.get("result"):
        parts.append(t["result"])
    elif t.get("ended") and t.get("started"):
        parts.append(f"⏱ Took {dur(t['ended'] - t['started'])}")
    if t.get("error") and s_ == "failed":
        parts.append("⚠️ " + friendly(t["error"]))
    return "\n\n".join(parts)


def details_text(i, t):
    m, hm = t.get("meta", {}), (lambda x: time.strftime("%H:%M:%S", time.localtime(x)))
    lines = [f"📄 <b>Task {i} details</b>", f"Type: {esc(m.get('type', 'task'))}", f"From: {esc(m.get('source', '-'))}",
             f"To: {esc(m.get('dest', '-'))}", f"Created: {esc(t['time'])}", f"State: {STATE[t['state']]}"]
    if t.get("started"):
        lines.append(f"Started: {hm(t['started'])}")
    if t.get("ended"):
        lines.append(f"Finished: {hm(t['ended'])} ({dur(t['ended'] - t['started'])})")
    if t.get("bytes"):
        lines.append(f"Size: {human(t['bytes'])}")
    if t.get("error"):
        lines.append("Error: <code>" + esc(t["error"][-150:]) + "</code>")
    return "\n".join(lines)


async def refresh(tid, body=None):
    t = tasks.get(tid)
    if t and t.get("card"):
        try:
            await t["card"].edit(card_text(tid, t, body), reply_markup=task_kb(tid, t))
        except Exception:
            pass


async def worker():
    while True:
        async with gate:
            while busy() >= state["settings"]["conc"]:
                await asyncio.sleep(1)
            tid, make, msg = await queue.get()
            t = tasks.get(tid)
            if not t or t["state"] == "cancelled":
                if t:
                    await refresh(tid)
                continue
            t["state"], t["started"] = "running", time.time()
        log.info("task %s started: %s", tid, t["name"])
        await refresh(tid, "<i>Starting…</i>")
        if state["settings"]["n_start"]:
            await msg.reply(f"▶️ <b>Started</b> · <code>{esc(t['name'][:60])}</code>")
        cur.set(tid)
        retries = state["settings"]["retries"]
        for attempt in range(retries + 1):
            t["job"] = asyncio.create_task(make())
            try:
                await t["job"]
                t["state"] = "done"
                break
            except asyncio.CancelledError:
                t["state"] = "cancelled"
                break
            except Exception as e:
                t["state"], t["error"] = "failed", str(e)[-300:]
                log.error("task %s failed: %s", tid, str(e)[-300:])
                if attempt < retries:
                    await refresh(tid, f"⚠️ Failed, trying again ({attempt + 1}/{retries})")
                    await asyncio.sleep(5)
                    t["state"] = "running"
        t["ended"] = time.time()
        log.info("task %s %s", tid, t["state"])
        hb.info("after task %s: ram_free=%s disk_free=%s load=%.1f", tid, human(meminfo()["MemAvailable"]),
                human(shutil.disk_usage("/").free), os.getloadavg()[0])
        asyncio.create_task(push_log())
        state["history"] = (state["history"] + [{"id": tid, "name": t["name"][:80], "state": t["state"],
                                                 "at": time.strftime("%d %b %H:%M"), "dur": int(t["ended"] - t["started"])}])[-50:]
        state["stats"]["tasks"] += 1
        state["stats"]["bytes"] += t.get("bytes", 0)
        save_state()
        await refresh(tid)
        key = {"done": "n_done", "failed": "n_fail"}.get(t["state"])
        if key and state["settings"][key]:
            await msg.reply(f"{ICON[t['state']]} <b>{STATE[t['state']]}</b> · <code>{esc(t['name'][:60])}</code>")


async def add(msg, name, make, card=None, meta=None):
    tid = next(ids)
    t = tasks[tid] = {"name": name, "state": "queued", "job": None, "make": make, "msg": msg,
                      "time": time.strftime("%d %b %H:%M"), "meta": meta or {}}
    text, kb = card_text(tid, t, "<i>Waiting in line…</i>"), task_kb(tid, t)
    t["card"] = await card.edit(text, reply_markup=kb) if card else await msg.reply(text, reply_markup=kb)
    await queue.put((tid, make, msg))


HOLD = {}
SPEEDS = ["ultrafast", "veryfast", "faster", "fast", "medium", "slow", "slower"]
CODEC = {"h264": ("libx264", "H.264", "h264"), "h265": ("libx265", "H.265", "hevc"),
         "av1": ("libsvtav1", "AV1", "av1"), "vp9": ("libvpx-vp9", "VP9", "vp9")}
AUDIO = {"aac96": "AAC 96k", "aac128": "AAC 128k", "aac192": "AAC 192k", "opus96": "Opus 96k", "opus128": "Opus 128k"}
MODES = {"auto": "Auto", "encode": "Always encode", "copy": "Copy"}
ENC_CYCLE = {"codec": list(CODEC), "crf": [18, 20, 23, 26, 28, 30, 32, 36, 38], "res": ["orig", 2160, 1440, 1080, 720, 480, 360],
             "speed": list(range(7)), "audio": list(AUDIO), "ext": ["mp4", "mkv", "webm"], "fps": ["orig", 60, 30, 24], "subs": [True, False]}
SAVE_KEYS = ["codec", "crf", "res", "speed", "audio", "ext", "fps", "subs", "vmode", "amode"]
BASE_PRESETS = {  # CRF differs per codec for about the same quality
    "Balanced": {"crf": {"h264": 23, "h265": 28, "av1": 32, "vp9": 31}, "res": "orig", "speed": 4, "audio": "aac128", "ext": "mp4", "subs": True},
    "High quality": {"crf": {"h264": 18, "h265": 23, "av1": 26, "vp9": 24}, "res": "orig", "speed": 5, "audio": "aac192", "ext": "mp4", "subs": True},
    "Small file": {"crf": {"h264": 28, "h265": 32, "av1": 38, "vp9": 36}, "res": 720, "speed": 4, "audio": "aac96", "ext": "mp4", "subs": True},
    "Phone (720p)": {"crf": {"h264": 26, "h265": 30, "av1": 34, "vp9": 34}, "res": 720, "speed": 1, "audio": "aac128", "ext": "mp4", "subs": False},
    "Web (VP9)": {"codec": "vp9", "crf": {"vp9": 31}, "res": "orig", "speed": 4, "audio": "opus96", "ext": "webm", "subs": False}}


def apply_preset(e, name):
    p = BASE_PRESETS.get(name)
    if p:
        p = dict(p)
        codec, crfs = p.pop("codec", e["codec"]), p.pop("crf")
        e.update(p)
        e["codec"], e["crf"] = codec, crfs.get(codec, crfs["vp9"] if "vp9" in crfs else 23)
    elif name in state["my_presets"]:
        e.update(state["my_presets"][name])
    else:
        return e
    e["preset"] = name
    return e


def new_enc():
    e = {"codec": "h264", "crf": 23, "res": "orig", "speed": 4, "audio": "aac128", "ext": "mp4", "fps": "orig", "subs": True,
         "vmode": "auto", "amode": "auto", "test": False, "preset": "Balanced"}
    return apply_preset(e, state.get("enc_default", "Balanced"))


def enc_fix(e):
    e = dict(e)
    if e["ext"] == "webm":
        if e["codec"] in ("h264", "h265"):
            e["ext"] = "mkv"
        elif e["audio"].startswith("aac"):
            e["audio"] = "opus128"
    return e


def enc_label(o):
    e = o["enc"]
    return "🎞 Encode" + (f": {CODEC[e['codec']][1]} · CRF {e['crf']}" + (" · 🧪 test" if e.get("test") else "") if e else "…")


def enc_screen(st):
    e = st["ops"]["enc"]
    f = enc_fix(e)
    note = f"\n⚠️ {CODEC[e['codec']][1]} cannot go in WebM, so MKV will be used." if f["ext"] != e["ext"] else ""
    res = "Original" if e["res"] == "orig" else f"{e['res']}p"
    fps = "Original" if e["fps"] == "orig" else f"{e['fps']} fps"
    text = ("🎞 <b>Encode video</b>\n<i>Applies to every video in this transfer. Tap a setting to change it.</i>\n\n"
            "📊 Lower CRF = better quality, bigger file. The preset picks the right CRF for each codec.\n"
            "🔁 <b>Auto</b> copies video or audio that already match your settings, so nothing is re-encoded for no reason.\n"
            "🧪 <b>Test first</b> encodes a 15 second sample and estimates the final size and time." + note)
    c = lambda t, k: Btn(t, f"~e:{k}")
    rows = [[c(f"⭐ Preset: {e['preset']}", "preset")],
            [c(f"🎬 Codec: {CODEC[e['codec']][1]}", "codec"), c(f"📊 CRF {e['crf']}", "crf")],
            [c(f"📐 Size: {res}", "res"), c(f"🚀 Speed: {SPEEDS[e['speed']]}", "speed")],
            [c(f"🎞 {fps}", "fps"), c("💬 Subs: " + ("Keep" if e["subs"] else "Drop"), "subs")],
            [c(f"🔊 {AUDIO[e['audio']]}", "audio"), c(f"📦 {e['ext'].upper()}", "ext")],
            [c(f"🎬 Video: {MODES[e['vmode']]}", "vmode"), c(f"🔊 Audio: {MODES[e['amode']]}", "amode")],
            [c("🧪 Test first: " + ("On" if e["test"] else "Off"), "test"), c("💾 Save preset", "save")]]
    if e["preset"] != "Custom":
        rows.append([c("📌 Set as default", "default")] + ([c("🗑 Delete preset", "delmy")] if e["preset"] in state["my_presets"] else []))
    return text, Kb(rows + [[c("✅ Done", "back"), c("🚫 Don't encode", "off")]])


async def probe_full(path):
    try:
        d = jparse(await run("ffprobe", "-v", "quiet", "-print_format", "json", "-show_streams", "-show_format", path))
    except Exception:
        return None
    v = next((s for s in d["streams"] if s.get("codec_type") == "video"), None)
    a = next((s for s in d["streams"] if s.get("codec_type") == "audio"), None)
    br = lambda s: int((s or {}).get("bit_rate") or 0)
    fbr, ab = int(d.get("format", {}).get("bit_rate") or 0), br(a)

    def fps(x):
        n, _, m = (x or "0/1").partition("/")
        try:
            return float(n) / float(m or 1)
        except (ValueError, ZeroDivisionError):
            return 0.0
    return {"dur": float(d.get("format", {}).get("duration") or 0),
            "v": {"codec": v["codec_name"], "h": v.get("height", 0), "fps": fps(v.get("avg_frame_rate")), "br": br(v) or max(0, fbr - ab)} if v else None,
            "a": {"codec": a["codec_name"], "br": ab} if a else None}


def efficient_rate(h, codec):  # about how many bits per second still counts as "already small"
    base = 20e6 if h >= 2000 else 12e6 if h >= 1400 else 6e6 if h >= 1000 else 3.5e6 if h >= 700 else 1.8e6 if h >= 450 else 1.2e6
    return base * {"h264": 1.0, "h265": 0.6, "av1": 0.5, "vp9": 0.65}[codec]


def plan(info, e):
    f = enc_fix(e)
    v, a = (info or {}).get("v"), (info or {}).get("a")
    vcopy = acopy = False
    why_v = f"encode → {CODEC[f['codec']][1]} CRF {f['crf']}"
    if v and f["vmode"] != "encode":
        same = v["codec"] == CODEC[f["codec"]][2]
        fits = (f["res"] == "orig" or v["h"] <= int(f["res"])) and (f["fps"] == "orig" or v["fps"] <= float(f["fps"]) + 0.5)
        small = v["br"] and v["br"] <= efficient_rate(v["h"], f["codec"])
        if f["vmode"] == "copy" or (same and fits and small):
            vcopy, why_v = True, f"copy · already {CODEC[f['codec']][1] if same else v['codec']}" + (f" at {v['br'] / 1e6:.1f} Mbps" if v["br"] else "")
    if vcopy and f["ext"] == "webm" and v["codec"] not in ("vp9", "av1", "vp8"):
        f["ext"] = "mkv"
    why_a = f"encode → {AUDIO[f['audio']]}"
    if a and f["amode"] != "encode":
        want = "aac" if f["audio"].startswith("aac") else "opus"
        target = int("".join(ch for ch in f["audio"] if ch.isdigit())) * 1000
        ok = a["codec"] == want and (not a["br"] or a["br"] <= target * 1.1)  # unknown bitrate counts as fine
        if f["amode"] == "copy" or ok:
            acopy, why_a = True, f"copy · already {a['codec'].upper()}"
    if acopy and f["ext"] == "webm" and a["codec"] not in ("opus", "vorbis"):
        f["ext"] = "mkv"
    if acopy and f["ext"] == "mp4" and a["codec"] not in ("aac", "mp3", "ac3", "eac3", "alac"):
        acopy, why_a = False, f"encode → {AUDIO[f['audio']]} (MP4 cannot hold {a['codec']})"
    return {"f": f, "vcopy": vcopy, "acopy": acopy, "why_v": why_v, "why_a": why_a if a else "no audio",
            "same_box": bool(info) and vcopy and (acopy or not a) and f["subs"]}


def enc_cmd(p, out, pl, info, ss=None, t=None):
    e = pl["f"]
    crf, sp = str(e["crf"]), e["speed"]
    vf = (["scale=-2:'min(%s,ih)'" % e["res"]] if e["res"] != "orig" else []) + ([f"fps={e['fps']}"] if e["fps"] != "orig" else [])
    if pl["vcopy"]:
        video = ["-c:v", "copy"] + (["-tag:v", "hvc1"] if info and info["v"]["codec"] == "hevc" and e["ext"] == "mp4" else [])
        vf = []
    else:
        video = {"h264": ["-c:v", "libx264", "-crf", crf, "-preset", SPEEDS[sp], "-pix_fmt", "yuv420p"],
                 "h265": ["-c:v", "libx265", "-crf", crf, "-preset", SPEEDS[sp], "-pix_fmt", "yuv420p", "-tag:v", "hvc1", "-x265-params", "log-level=error"],
                 "av1": ["-c:v", "libsvtav1", "-crf", crf, "-preset", str([12, 10, 8, 7, 6, 4, 2][sp]), "-pix_fmt", "yuv420p"],
                 "vp9": ["-c:v", "libvpx-vp9", "-crf", crf, "-b:v", "0", "-cpu-used", str([5, 4, 3, 2, 2, 1, 0][sp]), "-row-mt", "1", "-pix_fmt", "yuv420p"]}[e["codec"]]
    a = e["audio"]
    audio = ["-c:a", "copy"] if pl["acopy"] else ["-c:a", "aac" if a.startswith("aac") else "libopus", "-b:a", re.sub(r"\D", "", a) + "k"]
    maps = ["-map", "0:v:0", "-map", "0:a?"]
    if e["subs"] and e["ext"] != "webm":
        maps += ["-map", "0:s?", "-c:s", "mov_text" if e["ext"] == "mp4" else "copy"]
    return (["ffmpeg", "-y", "-nostdin", "-loglevel", "error", "-progress", "pipe:1", "-nostats"] + (["-ss", str(ss), "-t", str(t)] if ss is not None else [])
            + ["-i", p] + maps + (["-vf", ",".join(vf)] if vf else []) + video + audio + (["-movflags", "+faststart"] if e["ext"] == "mp4" else []) + [out])


async def ffmpeg_run(cmd, duration, status, head, tail=""):
    p = await asyncio.create_subprocess_exec(*LOW, *cmd, stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.STDOUT,
                                             stdin=asyncio.subprocess.DEVNULL)
    track(p)
    pos, speed, err = 0.0, 0.0, []
    try:
        async for line in p.stdout:
            t = line.decode(errors="replace").strip()
            if t.startswith(("out_time_us=", "out_time_ms=")):
                try:
                    pos = int(t.split("=", 1)[1]) / 1_000_000
                except ValueError:
                    pass
            elif t.startswith("speed="):
                try:
                    speed = float(t.split("=", 1)[1].rstrip("x ") or 0)
                except ValueError:
                    speed = 0.0
            elif t.startswith("progress="):
                if duration:
                    eta = (duration - pos) / speed if speed else None
                    await status.set(prog_block(head, min(99, int(pos * 100 / duration)), eta=eta,
                                                tail=tail + (f"\n🚀 {speed:.1f}x realtime" if speed else "")))
            elif t and not re.match(r"^[a-z_0-9]+=", t):
                err.append(t)
        await p.wait()
    finally:
        track(p, False)
        if p.returncode is None:
            p.kill()
    if p.returncode:
        raise RuntimeError("\n".join(err[-4:]) or "ffmpeg failed")


async def encode_all(folder, e, status, stats):
    vids = [x for x in files_in(folder) if x.lower().endswith(VID)]
    for i, p in enumerate(vids, 1):
        info = await probe_full(p)
        pl = plan(info, e)
        f, before = pl["f"], os.path.getsize(p)
        entry = {"name": os.path.basename(p), "before": before, "v": "copied" if pl["vcopy"] else "encoded",
                 "a": "copied" if pl["acopy"] else "encoded", "kept": False}
        if pl["same_box"] and p.lower().endswith("." + f["ext"]):
            stats.append({**entry, "after": before, "v": "kept", "a": "kept", "skipped": True})
            continue
        base = os.path.splitext(p)[0]
        out = base + ".enc." + f["ext"]
        head = "📦 <b>Remuxing</b>" if pl["vcopy"] and pl["acopy"] else "🎞 <b>Encoding</b>"
        tail = (f"📄 <code>{esc(os.path.basename(p))}</code>\n🗂 Video {i} of {len(vids)}\n🎬 Video: {esc(pl['why_v'])}\n🔊 Audio: {esc(pl['why_a'])}")
        await ffmpeg_run(enc_cmd(p, out, pl, info), (info or {}).get("dur", 0), status, head, tail)
        after = os.path.getsize(out)
        if not pl["vcopy"] and after >= before:  # never make it bigger
            os.remove(out)
            entry.update(after=before, kept=True)
        else:
            os.remove(p)
            os.rename(out, base + "." + f["ext"])
            entry["after"] = after
        stats.append(entry)


async def run_test(folder, ops, status, tk):
    tid = cur.get(None)
    if tk is not None:
        tk["stage"] = "test"
    await process(folder, {**ops, "enc": None, "cv": False, "mp3": False, "ar": False, "sp": False}, status)
    vids = [x for x in files_in(folder) if x.lower().endswith(VID)]
    if not vids:
        return False
    e = ops["enc"]
    infos = [await probe_full(x) for x in vids]
    pl = plan(infos[0], e)
    if not infos[0] or not infos[0]["dur"] or (pl["vcopy"] and pl["acopy"]):
        return False
    dur_, length = infos[0]["dur"], min(15, infos[0]["dur"])
    start = round(max(0, min(dur_ * 0.3, dur_ - length)), 1)
    tmp = tempfile.mkdtemp()
    try:
        out = os.path.join(tmp, "sample." + pl["f"]["ext"])
        t_a = time.time()
        await ffmpeg_run(enc_cmd(vids[0], out, pl, infos[0], ss=start, t=length), length, status, "🧪 <b>Test sample</b>",
                         f"📄 <code>{esc(os.path.basename(vids[0]))}</code>\n🎬 Video: {esc(pl['why_v'])}")
        took = max(time.time() - t_a, 0.1)
        sz, speed = os.path.getsize(out), length / took
        equiv = os.path.getsize(vids[0]) * length / infos[0]["dur"]
        ratio = sz / equiv if equiv else 1
        total_b = sum(os.path.getsize(x) for x in vids)
        est_size = total_b * ratio
        est_time = sum((i_ or {}).get("dur", 0) for i_ in infos) / speed
        cap = (f"🧪 Sample: {CODEC[pl['f']['codec']][1]} CRF {pl['f']['crf']}, {length:.0f} s from the middle\n"
               f"Estimate for all: ~{human(est_size)} ({(est_size - total_b) * 100 // total_b:+.0f}%) · ~{dur(est_time)} at {speed:.1f}x")
        if pl["f"]["ext"] == "mp4":
            w, h = (await probe(out))[1:]
            await app.send_video(OWNER, out, caption=cap, duration=int(length), width=w, height=h, supports_streaming=True)
        else:
            await app.send_document(OWNER, out, caption=cap)
    finally:
        shutil.rmtree(tmp, ignore_errors=True)
    HOLD[tid] = {"folder": folder, "at": time.time()}
    if tk is not None:
        tk["hold"] = tid
    set_result(f"🧪 <b>Test result</b> ({length:.0f} s sample sent to this chat)\n📦 Estimated size: <b>~{human(est_size)}</b> "
               f"(from {human(total_b)}, {(est_size - total_b) * 100 // total_b:+.0f}%)\n⏱ Estimated time: <b>~{dur(est_time)}</b> at {speed:.1f}x realtime\n"
               "<i>Rough estimate: busy scenes take longer and make bigger files.</i>\n\nHappy with it? Tap <b>Encode all</b>.")
    return True


def new_ops(**kw):
    return {"ex": False, "ar": False, "cv": False, "mp3": False, "sp": False, "del": False,
            "pw": None, "cap": None, "enc": None, **kw}


OPS = [("ex", "📦 Extract archives"), ("ar", "📚 Zip everything"), ("cv", "🗜 Compress video"),
       ("mp3", "🎵 Convert to MP3"), ("sp", "✂️ Split over 1.9 GB"), ("del", "🗑 Delete source after")]


def active(o):
    return sum(1 for k in ("ex", "ar", "cv", "mp3", "sp", "del") if o[k]) + bool(o["pw"]) + bool(o["cap"]) + bool(o["enc"])


def dest_kb(st):
    rows = [[Btn(("✅ " if d in st["sel"] else "⬜ ") + label(d), d)] for d in st["opts"]]
    n = active(st["ops"])
    rows.append([Btn("🛠 Options" + (f" ({n})" if n else ""), "~o:open")])
    return Kb(rows + [[Btn("▶ Start", "go"), Btn("✖ Cancel", "cancel")]])


def ops_kb(st):
    o = st["ops"]
    rows = [[Btn(("✅ " if o[k] else "⬜ ") + text, f"~o:{k}")] for k, text in OPS
            if k != "del" or st["src"][0] == "cloud"]
    rows.append([Btn(enc_label(o), "~e:open")])
    rows.append([Btn(("✅ " if o["pw"] else "🔐 ") + "Password…", "~o:pw"),
                 Btn(("✅ " if o["cap"] else "✍️ ") + "Caption…", "~o:cap")])
    rows.append([Btn("⬅ Back", "~o:back")])
    return Kb(rows)


async def ytmenu(m, url):
    wait = await m.reply("🔍 <i>Checking the link…</i>")
    try:
        out = await asyncio.wait_for(run("yt-dlp", "-J", "--no-playlist", "--socket-timeout", "20",
                                         "--retries", "2", *cookie_args(), "--", url), 90)
        info = jparse(out)
    except asyncio.TimeoutError:
        return await wait.edit("⏱ <b>Timed out</b>\n<i>The site may be blocking this server. Try the full address or add a cookies.txt file.</i>")
    except Exception as e:
        return await wait.edit("⚠️ " + friendly(e))
    fmts = [(f["height"], family(f.get("vcodec"))) for f in info.get("formats", [])
            if f.get("height") and f.get("vcodec") != "none"]
    hs = sorted({h for h, _ in fmts}, reverse=True)[:5]
    rows = [[Btn(f"{h}p", f"q:{h}")] for h in hs] + [[Btn("Best", "q:best"), Btn("🎵 MP3", "q:mp3")]]
    await wait.edit(f"🎬 <b>{esc(str(info.get('title', 'Video'))[:80])}</b>\n<i>Step 1 of 3 · pick a resolution</i>", reply_markup=Kb(rows))
    pending[wait.id] = {"yt": url, "fmts": fmts}


def container_kb(codec):
    exts = ["mp4", "mkv"] + (["webm"] if codec in ("vp9", "av01", "any") else [])
    return Kb([[Btn(e.upper(), f"m:{e}") for e in exts]])


def yt_args(st):
    h, codec, ext = st["h"], st["codec"], st["ext"]
    hf = "" if h == "best" else f"[height<={h}]"
    cf = "" if codec == "any" else f"[vcodec{CODECS[codec][1]}]"
    video = f"bv*{hf}{cf}"
    fmt = (f"{video}+ba[ext=m4a]/" if ext == "mp4" else "") + f"{video}+ba/b{hf}"
    return ["-f", fmt, "--merge-output-format", ext]


paths, ask, waiting_names, RES, LAST = {}, {}, {}, {}, {}
GREET = {"name": "there"}
ICON = {"queued": "⏳", "running": "🟢", "paused": "⏸", "done": "✅", "failed": "❌", "cancelled": "🚫"}
SHORT = {"🏠 Menu": "home", "☁️ Clouds": "clouds", "🔎 Search": "search", "📋 Tasks": "tasks"}
PROV = {"drive": "Google Drive", "mega": "MEGA", "dropbox": "Dropbox", "onedrive": "OneDrive", "box": "Box", "pcloud": "pCloud",
        "s3": "S3 storage", "sftp": "SFTP", "ftp": "FTP", "webdav": "WebDAV", "b2": "Backblaze B2", "local": "Local disk"}
PICON = {"drive": "🔺", "mega": "🔴", "dropbox": "🟦", "onedrive": "🔷", "box": "📦", "pcloud": "🅿️", "s3": "🪣",
         "sftp": "🖥", "ftp": "🖥", "webdav": "🌐", "b2": "🔥", "local": "💾"}
TYPES = {}
SHORTP = {"drive": "Drive", "mega": "MEGA", "dropbox": "Dropbox", "onedrive": "OneDrive", "box": "Box", "pcloud": "pCloud",
          "s3": "S3", "sftp": "SFTP", "ftp": "FTP", "webdav": "WebDAV", "b2": "B2", "local": "Local"}
LOGO_DIR = os.path.join(os.path.dirname(os.path.abspath(__file__)), "logos")
CYCLES = {"retries": [0, 1, 2, 3], "conc": [1, 2, 3, 4], "bw": ["", "2M", "5M", "10M", "20M"]}
STORAGE = {"data": {}, "at": 0}
HELP = ("❓ <b>Help</b>\n\n"
        "📥 Send a file, a link or a t.me link, then pick where it goes. Several links, one per line, run as a batch.\n\n"
        "🔎 Search tips: <code>report ext:pdf min:10m max:2g</code>\n"
        "📁 Paths with spaces need no quotes: <code>/copy gdrive:My Folder mega1:</code>\n\n"
        "⌨️ <b>Commands</b>\n/menu /search /tasks /status /help\n/ls /get /copy /move /rename /delete /mkdir\n"
        "/link /dupes /sync /yt /pause /resume /cancel /retry /logs\n/addmega /addgdrive /removeremote")


def acct(r):
    return state["names"].get(r) or r.rstrip(":")


def bl(r):
    short = SHORTP.get(TYPES.get(r, ""))
    return f"☁️ {acct(r)}" + (f" · {short}" if short else "")


def label(d):
    return "✈️ Dump channel" if d == "tg" else "📱 This chat" if d == "me" else bl(d)


def nav(back=None):
    return ([Btn("⬅ Back", back)] if back else []) + [Btn("🏠 Menu", "~h:home")]


def counts():
    c = {k: 0 for k in STATE}
    for t in tasks.values():
        c[t["state"]] += 1
    return c


def home_kb(active=0):
    return Kb([[Btn("📤 File Transfer", "~h:transfer"), Btn("📥 Downloads", "~h:downloads")],
               [Btn("🔎 Search Files", "~h:search"), Btn("☁️ Cloud Storage", "~h:clouds")],
               [Btn("📋 My Tasks" + (f" ({active})" if active else ""), "~h:tasks"), Btn("🧲 Torrents", "~h:torrents")],
               [Btn("🗂 File Manager", "~h:files"), Btn("⚙️ Settings", "~h:settings")],
               [Btn("⬆️ Upload", "~h:upload"), Btn("🕘 History", "~h:history"),
                Btn("🔔 Alerts", "~h:notify"), Btn("❓ Help", "~h:help")]])


async def remote_types():
    out = await run("rclone", "listremotes", "--long")
    res = {p[0]: (p[1] if len(p) > 1 else "") for p in (l.split() for l in out.splitlines()) if p}
    TYPES.clear()
    TYPES.update(res)
    return res


async def storage_info(force=False):
    remotes = list(await remote_types())
    if not force and STORAGE["data"] and time.time() - STORAGE["at"] < 300 and set(STORAGE["data"]) == set(remotes):
        return STORAGE["data"]

    async def one(r):
        try:
            d = jparse(await asyncio.wait_for(run("rclone", "about", "--json", "--", r), 30))
            return r, (d.get("used") or 0, d.get("total"), d.get("free"))
        except Exception:
            return r, None
    STORAGE["data"] = dict(await asyncio.gather(*[one(r) for r in remotes]))
    STORAGE["at"] = time.time()
    return STORAGE["data"]


def storage_line():
    vals = [v for v in STORAGE["data"].values() if v and v[1]]
    return f"{sum(v[0] for v in vals) * 100 // sum(v[1] for v in vals)}%" if vals else "…"


async def storage_text():
    lines = []
    for r, v in (await storage_info()).items():
        name = esc(bl(r))
        if not v:
            lines.append(f"<b>{name}</b> · not available")
        elif v[1]:
            p = v[0] * 100 // v[1]
            lines.append(f"<b>{name}</b>\n{bar(p)} {p}% · {human(v[0])} of {human(v[1])}")
        else:
            lines.append(f"<b>{name}</b> · {human(v[0])} used")
    return "\n".join(lines) or "No clouds connected"


async def flash(chat_id, text, secs=4):
    m = await app.send_message(chat_id, text)
    await asyncio.sleep(secs)
    try:
        await m.delete()
    except Exception:
        pass


async def screen(name, chat_id):
    name, _, arg = name.partition(".")
    c = counts()
    active = c["running"] + c["paused"]
    if name == "home":
        if time.time() - STORAGE["at"] > 300:
            asyncio.create_task(storage_info())
        return (f"<b>Clouds Courier</b>\n👋 Welcome back, {esc(GREET['name'])}\n\n"
                f"🟢 Active tasks: <b>{active}</b> · ⏳ Queued: <b>{c['queued']}</b>\n💾 Storage used: <b>{storage_line()}</b>"), home_kb(active)
    if name == "transfer":
        return ("📤 <b>File Transfer</b>\n<i>Choose how to move your files.</i>",
                Kb([[Btn("✈️➡️☁️ Telegram → Cloud", "~h:t_tg"), Btn("☁️➡️✈️ Cloud → Telegram", "~h:t_ct")],
                    [Btn("☁️➡️☁️ Cloud → Cloud", "~h:t_cc"), Btn("✈️➡️✈️ Telegram → Telegram", "~h:t_tt")],
                    [Btn("📚 Batch and multiple destinations", "~h:t_batch")], nav()]))
    texts = {"t_tg": ("Telegram → Cloud", "Send or forward a file here. Then pick the cloud to save it in."),
             "t_ct": ("Cloud → Telegram", "Open Cloud Storage, tap a file or folder, then choose <b>Send to…</b> and pick Dump channel or This chat."),
             "t_cc": ("Cloud → Cloud", "Open Cloud Storage, tap a file or folder, then choose <b>Send to…</b> and tick another cloud."),
             "t_tt": ("Telegram → Telegram", "Not available yet."),
             "t_batch": ("Batch and multiple destinations", "Send several links in one message, one per line. On the destination screen, tick more than one place.")}
    if name in texts:
        rows = [[Btn("☁️ Open Cloud Storage", "~h:clouds")]] if name in ("t_ct", "t_cc") else []
        return f"📤 <b>{texts[name][0]}</b>\n<i>{texts[name][1]}</i>", Kb(rows + [nav("~h:transfer")])
    if name == "downloads":
        return ("📥 <b>Downloads</b>\n<i>Pick a type, or just paste a link in the chat.</i>",
                Kb([[Btn("🔗 Direct link", "~h:d_link"), Btn("▶️ YouTube", "~h:d_yt")],
                    [Btn("🌐 Website", "~h:d_web"), Btn("🕘 History", "~h:history")], [Btn("⚙️ Settings", "~h:settings")], nav()]))
    if name in ("d_link", "d_yt", "d_web"):
        ask[chat_id] = ("link" if name == "d_link" else "yt", None)
        what = {"d_link": "a direct file link", "d_yt": "a YouTube link", "d_web": "a link to a page with a video"}[name]
        return f"📥 <b>Downloads</b>\n<i>Send {what} now.</i>", Kb([nav("~h:downloads")])
    if name == "search":
        remotes = list(await remote_types())
        sel = state["search_sel"]
        rows = [[Btn(("☑ " if sel is None else "☐ ") + "All clouds", "~s:all")]]
        rows += [[Btn(("☑ " if sel is None or r in sel else "☐ ") + bl(r), f"~s:t:{r}")] for r in remotes]
        rows += [[Btn("🕘 " + q[:30], switch_inline_query_current_chat=q[:60])] for q in state["recent"][:3]]
        idxline = (f"⚡ Index: {IDX['count']:,} files · updated {time.strftime('%H:%M', time.localtime(IDX['last']))}" if IDX["count"]
                   else "⏳ Index not ready yet") + (" · scanning…" if IDX["building"] else "")
        return (f"🔎 <b>Search Files</b>\n<i>Tap <b>Search as you type</b>, then type your words. Results update live.</i>\n\n"
                f"<i>Search in:</i>\n{idxline}\n💡 Add <code>ext:pdf</code> <code>min:10m</code> to filter.",
                Kb([[Btn("🔎 Search as you type", switch_inline_query_current_chat="")]] + rows
                   + [[Btn("⌨️ Type instead", "~s:go"), Btn("🔄 Re-scan", "~s:scan")], nav()]))
    if name in ("clouds", "files"):
        types = await remote_types()
        if time.time() - STORAGE["at"] > 300:
            asyncio.create_task(storage_info())
        rows = []
        for r in types:
            v = STORAGE["data"].get(r)
            pct = f" · {v[0] * 100 // v[1]}%" if v and v[1] else ""
            rows.append([Btn(f"{bl(r)}{pct}", f"~c:{r}" if name == "clouds" else f"~b:{pid(r)}")])
        if name == "files":
            if state["last"]:
                rows.append([Btn("⏩ Continue: " + state["last"][-24:], f"~b:{pid(state['last'])}")])
            rows.append([Btn("🔎 Find a file", "~h:search")])
            return "🗂 <b>File Manager</b>\n<i>Pick an account to browse. Rename, move, copy, delete and extract are on each file.</i>", Kb(rows + [nav()])
        rows.append([Btn("➕ Add account", "~h:add"), Btn("📊 Storage", "~h:storage")])
        return "☁️ <b>Cloud Storage</b>\n<i>Tap an account to browse or manage it.</i>", Kb(rows + [nav()])
    if name == "add":
        return ("➕ <b>Add account</b>\n<i>Which service?</i>",
                Kb([[Btn("Google Drive", "~m:addg:"), Btn("MEGA", "~m:addm:")], nav("~h:clouds")]))
    if name == "storage":
        return "📊 <b>Storage</b>\n\n" + await storage_text(), Kb([[Btn("🔄 Refresh", "~h:storage")], nav("~h:clouds")])
    if name == "tasks":
        if not arg:
            return (f"📋 <b>My Tasks</b>\n<i>{active} active · {c['queued']} queued · {c['failed']} failed</i>",
                    Kb([[Btn(f"🟢 Active ({active})", "~h:tasks.active"), Btn(f"⏳ Queued ({c['queued']})", "~h:tasks.queued")],
                        [Btn(f"✅ Completed ({c['done']})", "~h:tasks.done"), Btn(f"❌ Failed ({c['failed']})", "~h:tasks.failed")],
                        [Btn("🕘 History", "~h:history"), Btn("📊 Status", "~h:status")], nav()]))
        want = {"active": ("running", "paused"), "queued": ("queued",), "done": ("done",), "failed": ("failed", "cancelled")}.get(arg)
        items = [(i, t) for i, t in tasks.items() if (want and t["state"] in want) or (arg == "torrent" and "🧲" in t["name"])]
        rows = [[Btn(f"{ICON[t['state']]} #{i} {t['name'][:28]}", f"~t:{i}")] for i, t in items[-8:][::-1]]
        return (f"📋 <b>{arg.title()} tasks</b>" + ("" if items else "\n<i>Nothing here.</i>")), Kb(rows + [[Btn("🔄 Refresh", f"~h:tasks.{arg}")], nav("~h:tasks")])
    if name == "history":
        h = state["history"][-12:][::-1]
        lines = [f"{ICON.get(x['state'], '')} {esc(x['at'])} · {esc(x['name'][:36])} · {dur(x['dur'])}" for x in h]
        st = state["stats"]
        return (f"🕘 <b>History</b>\n<i>{st['tasks']} tasks · {human(st['bytes'])} moved</i>\n\n" + ("\n".join(lines) or "Nothing yet")), \
            Kb([[Btn("🗑 Clear", "~h:hclear")], nav("~h:tasks")])
    if name == "hclear":
        state["history"] = []
        save_state()
        return await screen("history", chat_id)
    if name == "torrents":
        if not TORRENT:
            return ("🧲 <b>Torrents</b>\n<i>Turned off on this host.</i>\nGoogle Colab restricts torrents, so turn them on only on your own server.",
                    Kb([nav()]))
        return "🧲 <b>Torrents</b>", Kb([[Btn("🔎 Search", "~h:t_search"), Btn("➕ Add magnet", "~h:t_magnet")],
                                       [Btn("📋 Active torrents", "~h:tasks.torrent")], nav()])
    if name in ("t_search", "t_magnet"):
        ask[chat_id] = ("tsearch" if name == "t_search" else "magnet", None)
        return f"🧲 <i>Send {'the words to search for' if name == 't_search' else 'the magnet link'} now.</i>", Kb([nav("~h:torrents")])
    if name == "settings":
        s = state["settings"]
        return ("⚙️ <b>Settings</b>",
                Kb([[Btn("🔔 Notifications ›", "~h:notify")],
                    [Btn(f"🧵 Concurrent tasks: {s['conc']}", "~g:conc")], [Btn(f"♻️ Auto-retry: {s['retries']}x", "~g:retries")],
                    [Btn("🗑 Auto-delete source: " + ("On" if s["auto_del"] else "Off"), "~g:auto_del")],
                    [Btn("🚦 Bandwidth: " + (s["bw"] + "B/s" if s["bw"] else "No limit"), "~g:bw")],
                    [Btn("🛡 Safe mode: " + ("On" if s["safe"] else "Off"), "~g:safe")],
                    [Btn("🤖 Automation rules ›", "~h:auto"), Btn("👤 Accounts ›", "~h:clouds")], nav()]))
    if name == "notify":
        s = state["settings"]
        t = lambda k, text: [Btn(("🟢 " if s[k] else "⚪ ") + text, f"~g:{k}")]
        return "🔔 <b>Notifications</b>\n<i>Tap to turn on or off.</i>", Kb([t("n_start", "▶️ Task started"), t("n_done", "✅ Task completed"),
                                                                             t("n_fail", "❌ Task failed"), t("n_warn", "⚠️ Storage warnings"), nav("~h:settings")])
    if name == "auto":
        return rules_screen()
    if name == "upload":
        return "⬆️ <b>Upload</b>\n<i>Send or forward a file to this chat. I will ask where it should go.</i>", Kb([nav()])
    if name == "status":
        return (f"📊 <b>Status</b>\n\n{sysinfo()}\n\n🟢 {active} running · ⏳ {c['queued']} queued · ❌ {c['failed']} failed\n\n"
                + await storage_text()), Kb([[Btn("🔄 Refresh", "~h:status")], nav("~h:tasks")])
    return HELP, Kb([nav()])


async def choose(msg, source, preset=None, ops=None, sel=None):
    remotes = list(await remote_types())
    ops = ops if ops is not None else new_ops(**{"del": state["settings"]["auto_del"] and source[0] == "cloud", **(preset or {})})
    st = {"src": source, "opts": ["tg", "me"] + remotes, "sel": set(sel or []), "ops": ops}
    menu = await msg.reply(review_text(st), reply_markup=dest_kb(st), quote=True)
    pending[menu.id] = st


def review_text(st):
    o = st["ops"]
    steps = [n for k, n in (("ex", "Extract"), ("enc", "Encode"), ("cv", "Compress"), ("mp3", "MP3"), ("ar", "Zip"), ("sp", "Split"), ("del", "Delete source")) if o[k]]
    dests = ", ".join(esc(label(d)) for d in st["opts"] if d in st["sel"]) or "<i>none yet</i>"
    return (f"📤 <b>Review transfer</b>\n{esc(describe(st['src']))}\n\n📤 <b>To:</b> {dests}"
            + (f"\n🛠 <b>Steps:</b> {', '.join(steps)}" if steps else "") + "\n\n<i>Pick destinations, then press Start.</i>")


def pid(path, is_dir=True):
    if len(paths) > 3000:
        paths.clear()
    k = str(len(paths))
    paths[k] = (path, is_dir)
    return k


def join(base, name):
    return base + name if base.endswith((":", "/")) else f"{base}/{name}"


def parent(path):
    path = path.rstrip("/")
    rest = path.split(":", 1)[1]
    if rest == "":
        return None
    if "/" in rest:
        return path.rsplit("/", 1)[0]
    return path.split(":", 1)[0] + ":"


def sizeparse(s):
    m = re.fullmatch(r"(\d+(?:\.\d+)?)([kmg]?)b?", s.lower())
    return int(float(m.group(1)) * {"": 1, "k": 1024, "m": 1024 ** 2, "g": 1024 ** 3}[m.group(2)]) if m else None


def jlist(out):
    m = re.search(r"\[\s*(\{|\])", out)
    if not m:
        raise RuntimeError(out.strip()[-400:] or "No data returned")
    return json.JSONDecoder().raw_decode(out[m.start():])[0]


def meminfo():
    d = {}
    for line in open("/proc/meminfo"):
        k, _, v = line.partition(":")
        if v.split():
            d[k] = int(v.split()[0]) * 1024
    return d


def sysinfo():
    mem, du, up = meminfo(), shutil.disk_usage("/"), int(time.time() - STARTED)
    ram, disk = 100 - mem["MemAvailable"] * 100 // mem["MemTotal"], du.used * 100 // du.total
    return (f"🧠 RAM   {bar(ram)} {ram}%\n💾 Disk  {bar(disk)} {disk}% · {human(du.free)} free\n"
            f"🖥 CPU load {os.getloadavg()[0]:.1f} of {os.cpu_count()} · ⏱ up {up // 3600}h {up % 3600 // 60}m")


async def folder_screen(path, page=0):
    items = jlist(await run("rclone", "lsjson", "--no-modtime", "--no-mimetype", "--", path))
    items.sort(key=lambda i: (not i["IsDir"], i["Name"].lower()))
    n, per = len(items), 8
    pages = max(1, -(-n // per))
    page = max(0, min(page, pages - 1))
    state["last"] = path
    rows = []
    for it in items[page * per:(page + 1) * per]:
        text = ("📁 " if it["IsDir"] else icon_for(it["Name"]) + " ") + it["Name"][:36] + ("" if it["IsDir"] else f" · {human(it['Size'])}")
        rows.append([Btn(text, f"~b:{pid(join(path, it['Name']), it['IsDir'])}")])
    here, par = pid(path), parent(path)
    row = [Btn("⬆ Up", f"~b:{pid(par)}") if par else Btn("☁️ Accounts", "~h:clouds")]
    if page > 0:
        row.append(Btn("◀", f"~p:{here}:{page - 1}"))
    if page < pages - 1:
        row.append(Btn("▶", f"~p:{here}:{page + 1}"))
    rows += [row, [Btn("📤 Send this folder", f"~a:send:{here}"), Btn("📁 New folder", f"~a:mkdir:{here}")],
             [Btn("🔄 Refresh", f"~p:{here}:{page}"), Btn("🏠 Menu", "~h:home")]]
    top = bl(path.split(":", 1)[0] + ":") + (" / " + path.split(":", 1)[1] if path.split(":", 1)[1] else "")
    return (f"📂 <b>{esc(top)}</b>\n{n} item(s)" + (f" · page {page + 1} of {pages}" if pages > 1 else "")
            + ("\n<i>This folder is empty.</i>" if not n else "")), Kb(rows)


async def file_screen(path):
    info = jparse(await run("rclone", "lsjson", "--stat", "--", path))
    k, par = pid(path, False), parent(path)
    rows = [[Btn("📥 Send to…", f"~a:send:{k}"), Btn("🔗 Share link", f"~a:link:{k}")],
            [Btn("✏️ Rename", f"~a:ren:{k}"), Btn("🗑 Delete", f"~a:del:{k}")]]
    if info["Name"].lower().endswith(ARCH):
        rows.append([Btn("📦 Extract…", f"~a:ex:{k}")])
    rows.append([Btn("⬅ Back", f"~b:{pid(par)}") if par else Btn("☁️ Accounts", "~h:clouds"), Btn("🏠 Menu", "~h:home")])
    return (f"{icon_for(info['Name'])} <b>{esc(info['Name'])}</b>\n\n📏 {human(info['Size'])} · "
            f"🗓 {esc(info.get('ModTime', '')[:16].replace('T', ' '))}\n🏷 {esc(info.get('MimeType', '?'))}\n"
            f"📍 <code>{esc(acct(path.split(':', 1)[0] + ':'))}</code>"), Kb(rows)


def results_view(k, page):
    r = RES[k]
    found, per = r["found"], 8
    pages = max(1, -(-len(found) // per))
    page = max(0, min(page, pages - 1))
    rows = [[Btn(f"{icon_for(p)} {p.rsplit('/', 1)[-1][:30]} · {human(sz)}", f"~b:{pid(p, False)}")] for p, sz in found[page * per:(page + 1) * per]]
    row = ([Btn("◀", f"~r:{k}:{page - 1}")] if page > 0 else []) + [Btn(f"{page + 1}/{pages}", f"~r:{k}:{page}")] \
        + ([Btn("▶", f"~r:{k}:{page + 1}")] if page < pages - 1 else [])
    by = {}
    for p, _ in found:
        by[bl(p.split(":", 1)[0] + ":")] = by.get(bl(p.split(":", 1)[0] + ":"), 0) + 1
    return (f"🔎 <b>{len(found)} result(s)</b> for <code>{esc(r['q'][:40])}</code>\n<i>" + " · ".join(f"{esc(n)} {c}" for n, c in by.items()) + "</i>" + (f"\n{esc(r['note'])}" if r.get("note") else ""),
            Kb(rows + [row, [Btn("🔎 New search", switch_inline_query_current_chat=""), Btn("🏠 Menu", "~h:home")]]))


INDEX_DB = os.environ.get("INDEX_DB", "/content/index.db" if os.path.isdir("/content") else "index.db")
IDX = {"building": False, "last": 0, "count": 0}
BOT = {"name": ""}
DRAFT = {}
INTERVALS = {60: "hour", 360: "6 hours", 720: "12 hours", 1440: "day"}


def _db():
    return sqlite3.connect(INDEX_DB)


def idx_reset():
    c = _db()
    c.execute("DROP TABLE IF EXISTS files_new")
    c.execute("CREATE TABLE files_new (id INTEGER PRIMARY KEY, remote TEXT, path TEXT, name TEXT, size INTEGER)")
    c.commit()
    c.close()


def idx_insert(rows):
    c = _db()
    c.executemany("INSERT INTO files_new (remote, path, name, size) VALUES (?,?,?,?)", rows)
    c.commit()
    c.close()


def idx_swap():
    c = _db()
    c.execute("DROP TABLE IF EXISTS files")
    c.execute("ALTER TABLE files_new RENAME TO files")
    n = c.execute("SELECT COUNT(*) FROM files").fetchone()[0]
    c.commit()
    c.close()
    return n


def idx_count():
    try:
        c = _db()
        n = c.execute("SELECT COUNT(*) FROM files").fetchone()[0]
        c.close()
        return n
    except sqlite3.Error:
        return 0


def idx_get(rowid):
    c = _db()
    row = c.execute("SELECT remote, path FROM files WHERE id = ?", (rowid,)).fetchone()
    c.close()
    return row


def idx_query(words, ext, mn, mx, remotes, limit=200):
    like = lambda w: "%" + w.replace("\\", "\\\\").replace("%", "\\%").replace("_", "\\_") + "%"
    q, args = "SELECT id, remote, path, size FROM files WHERE 1=1", []
    for w in words:
        q += " AND name LIKE ? ESCAPE '\\'"
        args.append(like(w))
    if ext:
        q += " AND name LIKE ? ESCAPE '\\'"
        args.append(like("." + ext)[:-1])
    if mn:
        q += " AND size >= ?"
        args.append(mn)
    if mx is not None:
        q += " AND size <= ?"
        args.append(mx)
    if remotes:
        q += " AND remote IN (%s)" % ",".join("?" * len(remotes))
        args += list(remotes)
    q += " ORDER BY length(name), name LIMIT ?"
    args.append(limit)
    c = _db()
    rows = c.execute(q, args).fetchall()
    c.close()
    return rows


async def build_index():
    if IDX["building"]:
        return
    IDX["building"] = True
    try:
        await asyncio.to_thread(idx_reset)
        for r in list(await remote_types()):
            p = await asyncio.create_subprocess_exec(
                *LOW, "rclone", "lsf", "-R", "--files-only", "--format", "ps", "--separator", "|", "--", r,
                stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.DEVNULL, stdin=asyncio.subprocess.DEVNULL)
            batch = []
            async for line in p.stdout:
                path, _, sz = line.decode(errors="replace").rstrip("\n").rpartition("|")
                if path and sz.isdigit():
                    batch.append((r, path, path.rsplit("/", 1)[-1], int(sz)))
                if len(batch) >= 2000:
                    await asyncio.to_thread(idx_insert, batch)
                    batch = []
            if batch:
                await asyncio.to_thread(idx_insert, batch)
            await p.wait()
        IDX["count"] = await asyncio.to_thread(idx_swap)
        IDX["last"] = time.time()
        log.info("index built: %s files", IDX["count"])
    except Exception as e:
        log.error("index failed: %s", str(e)[-200:])
    finally:
        IDX["building"] = False


def parse_query(text, remotes):
    words, ext, mn, mx, only = [], None, 0, None, None
    for t in text.split():
        low = t.lower()
        if t in remotes:
            only = [t]
        elif low.startswith("ext:"):
            ext = low[4:].lstrip(".")
        elif low.startswith("min:"):
            mn = sizeparse(low[4:]) or 0
        elif low.startswith("max:"):
            mx = sizeparse(low[4:])
        else:
            words.append(t)
    return words, ext, mn, mx, only


async def live_search(only, words, ext, mn, mx):
    pat = f"*{' '.join(words)}*" + (f".{ext}" if ext else "")

    async def one(r):
        try:
            out = await asyncio.wait_for(run("rclone", "lsf", "-R", "--files-only", "--ignore-case", "--include", pat,
                                             "--format", "ps", "--separator", "|", "--", r), 120)
        except Exception:
            return []
        res = []
        for line in out.splitlines():
            p, _, sz = line.rpartition("|")
            if p and sz.isdigit() and int(sz) >= mn and (mx is None or int(sz) <= mx):
                res.append((join(r, p), int(sz)))
        return res
    return [x for part in await asyncio.gather(*[one(r) for r in only]) for x in part]


async def do_search(m, text):
    remotes = list(await remote_types())
    sel = state["search_sel"]
    words, ext, mn, mx, only = parse_query(text, remotes)
    only = only or [r for r in remotes if sel is None or r in sel]
    if not (words or ext):
        return await m.reply("Type a word or a filter, such as <code>ext:pdf</code>")
    state["recent"] = ([text] + [x for x in state["recent"] if x != text])[:8]
    save_state()
    wait = await m.reply("🔎 <i>Searching…</i>")
    if IDX["count"]:
        rows = await asyncio.to_thread(idx_query, words, ext, mn, mx, only)
        found = [(join(r, p), sz) for _, r, p, sz in rows]
        note = f"⚡ Instant · index from {time.strftime('%H:%M', time.localtime(IDX['last']))}"
    else:
        found = await live_search(only, words, ext, mn, mx)
        note = "🐢 Live search · the index is not ready yet"
    if not found:
        return await wait.edit("🔎 <b>No matches</b>\n<i>Try fewer words or another filter.</i>", reply_markup=Kb([nav("~h:search")]))
    if len(RES) > 200:
        RES.clear()
    k = str(len(RES))
    RES[k] = {"found": found, "q": text, "note": note}
    t, kb = results_view(k, 0)
    await wait.edit(t, reply_markup=kb)


def rule_text(r):
    return (f"{'🟢' if r['on'] else '⏸'} <b>{esc(r['name'])}</b>\n📥 <code>{esc(r['src'])}</code>\n📤 <code>{esc(r['dst'])}</code>\n"
            f"🔁 Every {INTERVALS.get(r['every'], str(r['every']) + ' min')}"
            + (f"\n🕒 Last run {time.strftime('%d %b %H:%M', time.localtime(r['last']))}" if r["last"] else "\n🕒 Not run yet"))


def rule_kb(r):
    return Kb([[Btn("⏸ Disable" if r["on"] else "🟢 Enable", f"~u:t:{r['id']}"), Btn("▶️ Run now", f"~u:x:{r['id']}")],
               [Btn("🔁 Change interval", f"~u:i:{r['id']}"), Btn("🗑 Delete", f"~u:d:{r['id']}")], nav("~h:auto")])


def rules_screen():
    rows = [[Btn(f"{'🟢' if r['on'] else '⏸'} {r['name'][:24]} · {INTERVALS.get(r['every'], '?')}", f"~u:r:{r['id']}")] for r in state["rules"]]
    return ("🤖 <b>Automation rules</b>\n<i>Copies new and changed files on a schedule. Nothing is ever deleted.</i>\n\n"
            "⚠️ Rules run only while the bot is online. On Colab that is while your session is open. "
            "A server keeps them running all the time." + ("" if state["rules"] else "\n\n<i>No rules yet.</i>"),
            Kb(rows + [[Btn("➕ New rule", "~u:new")], nav("~h:settings")]))


async def run_rule(rule):
    rule["last"] = time.time()
    save_state()
    msg = await app.send_message(OWNER, f"⏱ <b>Scheduled</b> · {esc(rule['name'])}")
    await add(msg, f"⏱ {rule['name']}",
              lambda: rclone("copy", rule["src"], rule["dst"], status=Status(msg, "Scheduled", "🔁 <b>Syncing</b>"), flags=("--update",)),
              card=msg, meta={"type": "scheduled copy", "source": rule["src"], "dest": rule["dst"]})


async def scheduler():
    while True:
        await asyncio.sleep(30)
        for r in list(state["rules"]):
            try:
                name = f"⏱ {r['name']}"
                busy_ = any(t["name"] == name and t["state"] in ("queued", "running", "paused") for t in tasks.values())
                if r["on"] and not busy_ and time.time() - r["last"] >= r["every"] * 60:
                    await run_rule(r)
            except Exception as e:
                log.error("rule %s: %s", r.get("id"), str(e)[-150:])


@app.on_inline_query()
async def inline(_, iq):
    art = lambda title, desc="": InlineQueryResultArticle(
        title=title, description=desc, input_message_content=InputTextMessageContent(esc(title), parse_mode=ParseMode.HTML))
    if iq.from_user.id != OWNER:
        return await iq.answer([], cache_time=1)
    text = iq.query.strip()
    if not IDX["count"]:
        return await iq.answer([art("Index is still being built", "Try again in a minute")], cache_time=1, is_personal=True)
    remotes = list(TYPES) or list(await remote_types())
    words, ext, mn, mx, only = parse_query(text, remotes)
    if not (words or ext):
        return await iq.answer([art("Type to search your files", "Add ext:pdf or min:10m to filter")], cache_time=1, is_personal=True)
    sel = state["search_sel"]
    if not only and sel is not None:
        only = [r for r in remotes if r in sel]
    rows = await asyncio.to_thread(idx_query, words, ext, mn, mx, only, 30)
    res = [InlineQueryResultArticle(
        id=str(i), title=f"{icon_for(p)} {p.rsplit('/', 1)[-1]}", description=f"{human(sz)} · {acct(r)}",
        input_message_content=InputTextMessageContent(
            f"{icon_for(p)} <b>{esc(p.rsplit('/', 1)[-1])}</b>\n{human(sz)} · {esc(acct(r))}\n<code>{esc(p)}</code>", parse_mode=ParseMode.HTML),
        reply_markup=Kb([[Btn("📂 Open in bot", url=f"https://t.me/{BOT['name']}?start=f{i}")]])) for i, r, p, sz in rows]
    await iq.answer(res or [art("No matches", "Try fewer words")], cache_time=2, is_personal=True)


async def do_tsearch(m, query):
    if not (TORRENT and TORZNAB):
        return await m.reply("Torrent search needs ENABLE_TORRENT=1 and TORZNAB_URL (your own Jackett or Prowlarr link). " + TORRENT_OFF)
    res = await asyncio.to_thread(torznab, query)
    if not res:
        return await m.reply("No results")
    lines = [esc(f"{i + 1}. {r[0][:70]} · {human(r[1])} · seeders {r[2]}") for i, r in enumerate(res)]
    btns = [Btn(str(i + 1), f"r:{i}") for i in range(len(res))]
    menu = await m.reply("\n".join(lines), reply_markup=Kb([btns[:4], btns[4:]] if btns[4:] else [btns]))
    pending[menu.id] = {"res": [r[3] for r in res]}


def new_rid(name, existing):
    base = re.sub(r"[^a-z0-9]", "", name.lower())[:14] or "acct"
    rid, n = base, 1
    while rid + ":" in existing:
        n += 1
        rid = f"{base}{n}"
    return rid


async def send_signin(chat_id, rid, disp):
    if not (CID and CSEC):
        return await app.send_message(chat_id, "Add the GD_CLIENT_ID and GD_CLIENT_SECRET secrets first")
    waiting[chat_id] = (rid, disp)
    q = urllib.parse.urlencode({"client_id": CID, "redirect_uri": REDIRECT, "response_type": "code",
                                "scope": "https://www.googleapis.com/auth/drive https://www.googleapis.com/auth/userinfo.email",
                                "access_type": "offline", "prompt": "consent"})
    url = "https://accounts.google.com/o/oauth2/auth?" + q
    await app.send_message(chat_id, f'🔐 <b>Connect {esc(disp)}</b>\n1. <a href="{html.escape(url)}">Open this link</a> and sign in.\n'
                           "2. The next page fails to load. That is normal.\n3. Copy the full address from the address bar and send it here.")


async def finish_drive(m):
    rid, disp = waiting.pop(m.chat.id)
    code = urllib.parse.parse_qs(urllib.parse.urlparse(m.text.strip()).query).get("code", [""])[0]
    try:
        await m.delete()
    except Exception:
        pass
    try:
        token, email = await asyncio.to_thread(exchange, code)
        await run("rclone", "config", "create", rid, "drive", "scope", "drive",
                  "client_id", CID, "client_secret", CSEC, "token", token)
        state["names"][rid + ":"] = disp
        STORAGE["at"] = 0
        if email:
            state["emails"][rid + ":"] = email
        save_state()
        await app.send_message(m.chat.id, f"✅ <b>{esc(disp)}</b> connected" + (f"\n{esc(email)}" if email else ""))
    except Exception as e:
        await app.send_message(m.chat.id, f"⚠️ Sign-in failed. {friendly(e)}")


async def handle_ask(m, kind, data):
    text = m.text.strip()
    cid = m.chat.id
    try:
        if kind == "search":
            return await do_search(m, text)
        if kind == "rulesrc":
            await run("rclone", "lsf", "--max-depth", "1", "--", text)
            ask[cid] = ("ruledst", text)
            return await m.reply("📤 Now send the destination folder, for example <code>mega1:Backup</code>")
        if kind == "ruledst":
            await run("rclone", "mkdir", "--", text)
            DRAFT[cid] = {"src": data, "dst": text}
            return await m.reply("🔁 How often should it run?", reply_markup=Kb([[Btn("Every hour", "~u:mk:60"), Btn("Every 6 hours", "~u:mk:360")],
                                                                                [Btn("Every 12 hours", "~u:mk:720"), Btn("Every day", "~u:mk:1440")]]))
        if kind == "tsearch":
            return await do_tsearch(m, text)
        if kind == "magnet":
            return await (choose(m, ("torrent", text)) if text.startswith("magnet:") else m.reply("That is not a magnet link"))
        if kind == "yt":
            return await ytmenu(m, text)
        if kind in ("pw", "cap"):
            st = pending.get(data)
            if not st:
                return await m.reply("That menu expired. Send the file again")
            st["ops"][kind] = text
            if kind == "pw":
                try:
                    await m.delete()
                except Exception:
                    pass
            await app.edit_message_reply_markup(cid, data, ops_kb(st))
            return asyncio.create_task(flash(cid, "✅ Saved. Press ⬅ Back, then ▶ Start", 6))
        if kind == "rename":
            if "/" in text or ":" in text:
                return await m.reply("Use a plain name, without / or :")
            dst = split(data)[0] + text
            return await add(m, f"rename {data}", lambda: run("rclone", "moveto", "--", data, dst), meta={"type": "rename", "source": data, "dest": dst})
        if kind == "mkdir":
            await run("rclone", "mkdir", "--", join(data, text))
            return asyncio.create_task(flash(cid, "✅ Folder created"))
        if kind == "acctname":
            state["names"][data] = text[:30]
            save_state()
            return asyncio.create_task(flash(cid, f"✅ Renamed to {esc(text[:30])}"))
        if kind == "savepreset":
            st = pending.get(data)
            e = st["ops"]["enc"] if st else None
            if not e:
                return await m.reply("That menu expired. Send the file again")
            if text[:24] in BASE_PRESETS:
                return await m.reply("Pick a different name")
            state["my_presets"][text[:24]] = {k: e[k] for k in SAVE_KEYS}
            e["preset"] = text[:24]
            save_state()
            t_, kb_ = enc_screen(st)
            await app.edit_message_text(cid, data, t_, reply_markup=kb_)
            return asyncio.create_task(flash(cid, f"✅ Saved preset {esc(text[:24])}"))
        if kind == "newname":
            existing = (await run("rclone", "listremotes")).split()
            rid = new_rid(text, existing)
            if data == "drive":
                return await send_signin(cid, rid, text[:30])
            ask[cid] = ("megaemail", (rid, text[:30]))
            return await m.reply("What is the MEGA account email?")
        if kind == "megaemail":
            ask[cid] = ("megapw", (*data, text))
            return await m.reply("Now the password. I will delete your message.")
        if kind == "megapw":
            rid, name, email = data
            try:
                await m.delete()
            except Exception:
                pass
            await run("rclone", "config", "create", rid, "mega", "user", email, "pass", text)
            state["names"][rid + ":"], state["emails"][rid + ":"] = name, email
            STORAGE["at"] = 0
            save_state()
            return await app.send_message(cid, f"✅ <b>{esc(name)}</b> connected\n{esc(email)}")
    except Exception as e:
        return await m.reply(f"⚠️ {friendly(e)}")


def task_kb(i, t):
    s, row = t["state"], []
    if s in ("running", "paused", "queued"):
        row.append(Btn("✖ Cancel", f"~t:{i}:x"))
    if s == "running":
        row.append(Btn("⏸ Pause", f"~t:{i}:p"))
    if s == "paused":
        row.append(Btn("▶ Resume", f"~t:{i}:r"))
    if s in ("failed", "cancelled", "done"):
        row += [Btn("🔁 Retry", f"~t:{i}:t"), Btn("🗑 Remove", f"~t:{i}:d")]
    top = ([[Btn("▶ Encode all", f"~k:go:{i}"), Btn("⚙️ Change settings", f"~k:set:{i}")], [Btn("🗑 Discard sample", f"~k:del:{i}")]]
           if t.get("hold") in HOLD else [])
    return Kb(top + [row, [Btn("🔄 Refresh", f"~t:{i}"), Btn("📄 Details", f"~t:{i}:i"), Btn("📋 Tasks", "~h:tasks")]])


async def ui_inner(q):
    msg = q.message
    kind, _, rest = q.data[1:].partition(":")

    async def show(text, kb):
        if msg.photo:  # a logo screen cannot be edited into text, so replace it
            try:
                await msg.delete()
            except Exception:
                pass
            await app.send_message(msg.chat.id, text, reply_markup=kb)
            return
        try:
            await msg.edit(text, reply_markup=kb)
        except Exception as e:
            if "MESSAGE_NOT_MODIFIED" not in str(e):
                raise
    if kind == "h":
        return await show(*await screen(rest, msg.chat.id))
    if kind in ("b", "p"):
        if kind == "b":
            path, is_dir = paths.get(rest, (None, None))
            page = 0
        else:
            k, _, pg = rest.partition(":")
            path, is_dir, page = paths.get(k, (None, None))[0], True, int(pg)
        if not path:
            return "Expired. Open the menu again"
        return await show(*(await folder_screen(path, page) if is_dir else await file_screen(path)))
    if kind == "c":
        info = (await remote_types()).get(rest, "")
        v = (await storage_info()).get(rest)
        text = f"<b>{esc(bl(rest))}</b>\n{esc(PROV.get(info, info or 'Cloud'))}" + (f"\n{esc(state['emails'][rest])}" if rest in state["emails"] else "")
        if v and v[1]:
            text += f"\n\n{bar(v[0] * 100 // v[1])} {v[0] * 100 // v[1]}% · {human(v[0])} of {human(v[1])}"
        kb = Kb([[Btn("📂 Browse", f"~b:{pid(rest)}"), Btn("✏️ Rename", f"~m:ren:{rest}")],
                 [Btn("🗑 Disconnect", f"~m:del:{rest}")], nav("~h:clouds")])
        logo = os.path.join(LOGO_DIR, info + ".png")
        if info and os.path.exists(logo):
            try:
                await msg.delete()
            except Exception:
                pass
            await app.send_photo(msg.chat.id, logo, caption=text, reply_markup=kb)
            return None
        return await show(text, kb)
    if kind == "m":
        act, _, r = rest.partition(":")
        if act in ("addg", "addm"):
            ask[msg.chat.id] = ("newname", "drive" if act == "addg" else "mega")
            return await msg.reply("Name this account, for example <i>Work Drive</i>.")
        if act == "ren":
            ask[msg.chat.id] = ("acctname", r)
            return await msg.reply("Send the new name for this account.")
        if act == "del":
            return await show(f"🗑 <b>Disconnect {esc(acct(r))}?</b>\n<i>Your files stay in the cloud. Only the link to the bot is removed.</i>",
                              Kb([[Btn("Yes, disconnect", f"~m:yes:{r}"), Btn("Cancel", f"~c:{r}")]]))
        if act == "yes":
            if r == "gdrive:":
                return "This account holds the bot's backup. Keep it connected"
            await run("rclone", "config", "delete", r.rstrip(":"))
            state["names"].pop(r, None)
            state["emails"].pop(r, None)
            STORAGE["at"] = 0
            save_state()
            return await show(*await screen("clouds", msg.chat.id))
    if kind == "g":
        s = state["settings"]
        if rest in CYCLES:
            opts = CYCLES[rest]
            s[rest] = opts[(opts.index(s[rest]) + 1) % len(opts)] if s[rest] in opts else opts[0]
        elif rest in s:
            s[rest] = not s[rest]
        save_state()
        return await show(*await screen("notify" if rest.startswith("n_") else "settings", msg.chat.id))
    if kind == "s":
        act, _, r = rest.partition(":")
        remotes = (await run("rclone", "listremotes")).split()
        if act == "all":
            state["search_sel"] = None
        elif act == "t":
            cur_sel = set(remotes) if state["search_sel"] is None else set(state["search_sel"])
            cur_sel ^= {r}
            state["search_sel"] = None if cur_sel >= set(remotes) else sorted(cur_sel & set(remotes))
        elif act == "scan":
            asyncio.create_task(build_index())
            return "Scanning your clouds. Instant search updates when it finishes"
        elif act == "go":
            ask[msg.chat.id] = ("search", None)
            return await msg.reply("🔎 Send the words to search for.")
        elif act == "r":
            return await do_search(msg, state["recent"][int(r)])
        save_state()
        return await show(*await screen("search", msg.chat.id))
    if kind == "u":
        act, _, rid = rest.partition(":")
        if act == "new":
            ask[msg.chat.id] = ("rulesrc", None)
            return await msg.reply("📥 Send the source folder, for example <code>gdrive:Photos</code>")
        if act == "mk":
            d = DRAFT.pop(msg.chat.id, None)
            if not d:
                return "Start again with ➕ New rule"
            state["rule_seq"] += 1
            nm = lambda x: acct(x.split(":", 1)[0] + ":")
            state["rules"].append({"id": state["rule_seq"], "name": f"{nm(d['src'])} → {nm(d['dst'])}", "src": d["src"],
                                   "dst": d["dst"], "every": int(rid), "on": True, "last": time.time()})
            save_state()
            return await show(*rules_screen())
        rule = next((x for x in state["rules"] if str(x["id"]) == rid), None)
        if not rule:
            return "Rule not found"
        if act == "x":
            await run_rule(rule)
            return "Started"
        if act == "d":
            return await show(f"🗑 <b>Delete this rule?</b>\n<code>{esc(rule['name'])}</code>", Kb([[Btn("Yes, delete", f"~u:dy:{rid}"), Btn("Cancel", f"~u:r:{rid}")]]))
        if act == "dy":
            state["rules"].remove(rule)
            save_state()
            return await show(*rules_screen())
        if act == "t":
            rule["on"] = not rule["on"]
        elif act == "i":
            opts = list(INTERVALS)
            rule["every"] = opts[(opts.index(rule["every"]) + 1) % len(opts)] if rule["every"] in opts else opts[0]
        save_state()
        return await show(rule_text(rule), rule_kb(rule))
    if kind == "r":
        k, _, pg = rest.partition(":")
        if k not in RES:
            return "Expired. Search again"
        return await show(*results_view(k, int(pg)))
    if kind == "a":
        act, _, k = rest.partition(":")
        path = paths.get(k, (None, None))[0]
        if not path:
            return "Expired. Open the menu again"
        if act == "send":
            return await choose(msg, ("cloud", path))
        if act == "ex":
            return await choose(msg, ("cloud", path), {"ex": True})
        if act == "link":
            await msg.reply("🔗 " + esc((await run("rclone", "link", "--", path)).strip()))
        elif act in ("ren", "mkdir"):
            ask[msg.chat.id] = ("rename" if act == "ren" else "mkdir", path)
            await msg.reply("✏️ Send the new name now" if act == "ren" else "📁 Send the folder name now")
        elif act == "del":
            deletes[msg.id] = path
            await show(f"🗑 <b>Delete this?</b>\n<code>{esc(path)}</code>", Kb([[Btn("Yes, delete", "del"), Btn("No", "keep")]]))
        return None
    if kind == "t":
        i, _, act = rest.partition(":")
        t = tasks.get(int(i))
        if not t:
            return "Task not found"
        i = int(i)
        if act == "x":
            if t["state"] in ("running", "paused"):
                t["job"].cancel()
            elif t["state"] == "queued":
                t["state"] = "cancelled"
        elif act in ("p", "r"):
            if not t.get("pids"):
                return "Nothing to pause yet"
            for p in list(t["pids"]):
                os.kill(p, signal.SIGSTOP if act == "p" else signal.SIGCONT)
            t["state"] = "paused" if act == "p" else "running"
        elif act == "t":
            await add(t["msg"], t["name"], t["make"], meta=t.get("meta"))
            return "Retry queued"
        elif act == "d":
            if t["state"] in ("running", "paused"):
                return "Cancel it first"
            tasks.pop(i)
            return await show(*await screen("tasks", msg.chat.id))
        elif act == "i":
            return await show(details_text(i, t), Kb([[Btn("⬅ Back", f"~t:{i}")] + nav()]))
        await asyncio.sleep(0.5)
        return await show(card_text(i, t), task_kb(i, t))
    if kind == "e":
        st = pending.get(msg.id)
        if not st or "ops" not in st:
            return "Expired. Send it again"
        head = "🛠 <b>Options</b>\n<i>Tick what should happen before delivery.</i>"
        e = st["ops"]["enc"]
        if rest == "open":
            if not e:
                st["ops"]["enc"] = new_enc()
            return await show(*enc_screen(st))
        if rest == "back":
            return await show(head, ops_kb(st))
        if rest == "off":
            st["ops"]["enc"] = None
            return await show(head, ops_kb(st))
        if not e:
            return "Open Encode first"
        if rest == "preset":
            names = list(BASE_PRESETS) + list(state["my_presets"])
            i = names.index(e["preset"]) if e["preset"] in names else -1
            apply_preset(e, names[(i + 1) % len(names)])
        elif rest == "codec":
            opts = ENC_CYCLE["codec"]
            e["codec"] = opts[(opts.index(e["codec"]) + 1) % len(opts)]
            if e["preset"] in BASE_PRESETS and "codec" not in BASE_PRESETS[e["preset"]]:
                apply_preset(e, e["preset"])
            else:
                e["crf"], e["preset"] = BASE_PRESETS["Balanced"]["crf"][e["codec"]], "Custom"
        elif rest in ("vmode", "amode"):
            opts = list(MODES)
            e[rest] = opts[(opts.index(e[rest]) + 1) % len(opts)]
        elif rest == "test":
            e["test"] = not e["test"]
        elif rest == "save":
            ask[msg.chat.id] = ("savepreset", msg.id)
            return await msg.reply("💾 Send a name for this preset.")
        elif rest == "default":
            state["enc_default"] = e["preset"]
            save_state()
            return "Default preset set"
        elif rest == "delmy":
            state["my_presets"].pop(e["preset"], None)
            e["preset"] = "Custom"
            save_state()
        elif rest in ENC_CYCLE:
            opts = ENC_CYCLE[rest]
            e[rest] = opts[(opts.index(e[rest]) + 1) % len(opts)] if e[rest] in opts else opts[0]
            e["preset"] = "Custom"
        return await show(*enc_screen(st))
    if kind == "k":
        act, _, i = rest.partition(":")
        t = tasks.get(int(i))
        hid = t.get("hold") if t else None
        h = HOLD.get(hid)
        if not t or not h:
            return "That test has expired. Start again"
        if act == "del":
            shutil.rmtree(h["folder"], ignore_errors=True)
            HOLD.pop(hid, None)
            t["hold"] = None
            await refresh(int(i))
            return "Discarded"
        ops2 = copy.deepcopy(t["hold_info"]["ops"])
        ops2["ex"] = False
        ops2["enc"]["test"] = False
        dests = t["hold_info"]["dests"]
        if act == "set":
            return await choose(msg, ("held", hid), ops=ops2, sel=dests)
        t["hold"] = None
        await add(msg, t["name"].replace("🧪 Test · ", ""), lambda: transfer(("held", hid), dests, msg, ops2), meta=t.get("meta"))
        await refresh(int(i))
        return "Started"
    if kind == "o":
        st = pending.get(msg.id)
        if not st or "ops" not in st:
            return "Expired. Send it again"
        head = "🛠 <b>Options</b>\n<i>Tick what should happen before delivery.</i>"
        if rest == "open":
            return await show(head, ops_kb(st))
        if rest == "back":
            return await show(review_text(st), dest_kb(st))
        if rest in ("pw", "cap"):
            ask[msg.chat.id] = (rest, msg.id)
            return await msg.reply("🔐 Send the password now. I will delete your message." if rest == "pw" else "✍️ Send the caption now.")
        if rest in st["ops"]:
            st["ops"][rest] = not st["ops"][rest]
        return await show(head, ops_kb(st))
    return None


async def ui(q):
    alert = None
    try:
        r = await ui_inner(q)
        alert = r if isinstance(r, str) else None
    except Exception as e:
        log.error("ui error: %s", str(e)[-200:])
        alert = plain(friendly(e))[:190]
    try:
        await q.answer(alert, show_alert=bool(alert))
    except Exception:
        pass


async def monitor():
    last, beat = 0, 0
    while True:
        await asyncio.sleep(60)
        try:
            beat += 1
            hb.info("heartbeat ram_free=%s disk_free=%s load=%.1f running=%d", human(meminfo()["MemAvailable"]),
                    human(shutil.disk_usage("/").free), os.getloadavg()[0], busy())
            if busy() and beat % 2 == 0:
                asyncio.create_task(push_log())
            for k_, h_ in list(HOLD.items()):
                if time.time() - h_["at"] > 3600:
                    shutil.rmtree(h_["folder"], ignore_errors=True)
                    HOLD.pop(k_, None)
            if time.time() - IDX["last"] > 21600 and not IDX["building"]:
                asyncio.create_task(build_index())
            if time.time() - STORAGE["at"] > 600:
                await storage_info(True)
            warn = []
            if shutil.disk_usage("/").free < 1_000_000_000:
                warn.append("Disk space is under 1 GB")
            if meminfo()["MemAvailable"] < 300_000_000:
                warn.append("Memory is under 300 MB")
            for r, v in STORAGE["data"].items():
                if v and v[1] and v[0] * 100 // v[1] >= 90:
                    warn.append(f"{acct(r)} is {v[0] * 100 // v[1]}% full")
            if warn and state["settings"]["n_warn"] and time.time() - last > 3600:
                last = time.time()
                await app.send_message(OWNER, "⚠️ " + esc("\n".join(warn)))
        except Exception as e:
            log.error("monitor: %s", e)


@app.on_message(mine & filters.command(["start", "help", "menu"]))
async def help_(_, m):
    ask.pop(m.chat.id, None)
    GREET["name"] = (m.from_user.first_name if m.from_user else None) or "there"
    arg = m.command[1] if len(m.command) > 1 else ""
    if m.command[0] == "start" and re.fullmatch(r"f\d+", arg):
        row = await asyncio.to_thread(idx_get, int(arg[1:]))
        if row:
            text, kb = await file_screen(join(row[0], row[1]))
            return await m.reply(text, reply_markup=kb)
    if m.command[0] == "start":
        try:
            x = await m.reply("·", reply_markup=ReplyKeyboardRemove())
            await x.delete()
        except Exception:
            pass
    text, kb = await screen("help" if m.command[0] == "help" else "home", m.chat.id)
    await m.reply(text, reply_markup=kb)


@app.on_message(mine & filters.command(["remotes", "ls", "search", "get", "copy", "move", "rename", "delete", "yt", "pause", "resume", "torrents", "tsearch", "tasks", "cancel",
                                                  "status", "history", "logs", "mkdir", "link", "dupes", "sync", "retry"]))
async def commands(_, m):
    ask.pop(m.chat.id, None)
    try:
        text = m.text.translate({0x201C: '"', 0x201D: '"', 0x2018: "'", 0x2019: "'"})
        cmd, *a = shlex.split(text)
        cmd = cmd.lstrip("/").split("@")[0].lower()
    except ValueError:
        return await m.reply('Check your quotes. Example: /get "gdrive:My Folder"')
    log.info("command /%s", cmd)
    if cmd in ("get", "ls", "delete", "mkdir", "link", "dupes") and a:
        a = [" ".join(a)]  # a path with spaces needs no quotes here
    elif cmd == "search" and len(a) > 2:
        a = [a[0], " ".join(a[1:])]
    try:
        if cmd in ("copy", "move") and len(a) > 2:  # unquoted paths with spaces
            remotes = (await run("rclone", "listremotes")).split()
            paths = []
            for t in a:
                if not paths or any(t.startswith(r) for r in remotes):
                    paths.append(t)
                else:
                    paths[-1] += " " + t
            if len(paths) != 2:
                return await m.reply('Could not tell the paths apart. Use quotes: /copy "gdrive:My Folder" mega1:')
            a = paths
        if cmd == "remotes":
            await m.reply(esc(await run("rclone", "listremotes")) or "None configured")
        elif cmd == "ls":
            await m.reply(esc((await run("rclone", "lsf", "--", a[0]))[:3500]) or "Empty")
        elif cmd == "search":
            await do_search(m, " ".join(a))
        elif cmd == "get":
            await choose(m, ("cloud", a[0]))
        elif cmd == "yt":
            if not a[0].startswith("http"):
                raise ValueError("Send a web address")
            await ytmenu(m, a[0])
        elif cmd == "copy":
            src, dst = a[0], a[1]
            await add(m, f"copy {src}", lambda: rclone("copy", src, dst, status=Status(m, "Copying", "🔁 <b>Copying</b>")))
        elif cmd == "move":
            src, folder = a[0], a[1]
            name = split(src)[1]
            dst = folder + name if folder.endswith((":", "/")) else f"{folder}/{name}"
            await add(m, f"move {src}", lambda: run("rclone", "moveto", "--", src, dst))
        elif cmd == "rename":
            src, new = a[0], a[1]
            if "/" in new or ":" in new:
                raise IndexError
            dst = split(src)[0] + new
            await add(m, f"rename {src}", lambda: run("rclone", "moveto", "--", src, dst))
        elif cmd == "delete":
            split(a[0])
            menu = await m.reply(f"🗑 <b>Delete this?</b>\n<code>{esc(a[0])}</code>", reply_markup=Kb(
                [[Btn("Yes, delete", "del"), Btn("No", "keep")]]))
            deletes[menu.id] = a[0]
        elif cmd in ("pause", "resume"):
            t = tasks[int(a[0])]
            if t["state"] not in ("running", "paused") or not t.get("pids"):
                raise KeyError
            for pid in list(t["pids"]):
                os.kill(pid, signal.SIGSTOP if cmd == "pause" else signal.SIGCONT)
            t["state"] = "paused" if cmd == "pause" else "running"
            await m.reply("OK")
        elif cmd == "torrents":
            await m.reply("\n".join(esc(f"{i}: {t['state']} - {t['name']}") for i, t in tasks.items()
                                    if t["name"].startswith("torrent")) or "No torrent tasks")
        elif cmd == "tsearch":
            await do_tsearch(m, " ".join(a))
        elif cmd in ("tasks", "history", "status"):
            text, kb = await screen(cmd, m.chat.id)
            await m.reply(text, reply_markup=kb)
        elif cmd == "logs":
            if a and a[0] == "file":
                await app.send_document(m.chat.id, LOGFILE)
            else:
                await m.reply("<pre>" + esc("\n".join(open(LOGFILE).read().splitlines()[-40:])[-3800:]) + "</pre>")
        elif cmd == "mkdir":
            await run("rclone", "mkdir", "--", a[0])
            await m.reply("✅ Folder created")
        elif cmd == "link":
            await m.reply("🔗 " + esc((await run("rclone", "link", "--", a[0])).strip()))
        elif cmd == "dupes":
            out = await run("rclone", "dedupe", "--dedupe-mode", "list", "--", a[0])
            await m.reply("<pre>" + esc(out[-3500:].strip()) + "</pre>" if out.strip() else "No duplicates found")
        elif cmd == "sync":
            src, dst = a[0], a[1]
            await m.reply("Copies new and changed files. Nothing is deleted.")
            await add(m, f"sync {src}", lambda: rclone("copy", src, dst, status=Status(m, "Syncing", "🔁 <b>Syncing</b>"), flags=("--update",)))
        elif cmd == "retry":
            t = tasks[int(a[0])]
            await add(t["msg"], t["name"], t["make"])
        elif cmd == "cancel":
            t = tasks[int(a[0])]
            if t["state"] in ("running", "paused"):
                t["job"].cancel()
            elif t["state"] == "queued":
                t["state"] = "cancelled"
            await m.reply("OK")
    except (IndexError, KeyError):
        await m.reply("Check the command. See /help")
    except Exception as e:
        await m.reply(f"⚠️ {friendly(e)}")


@app.on_message(mine & filters.command(["addmega", "addgdrive", "removeremote"]))
async def accounts(_, m):
    cmd, *a = m.command
    say = lambda t: app.send_message(m.chat.id, t)
    try:
        name = a[0]
        if not NAME.fullmatch(name):
            return await say("Use letters, numbers and _ only, up to 20 characters")
        have = (await run("rclone", "listremotes")).split()
        if cmd == "removeremote":
            if name == "gdrive" or f"{name}:" not in have:
                return await say("Can't remove that one")
            await run("rclone", "config", "delete", name)
            return await say(f"Removed {name}. {await backup()}")
        if f"{name}:" in have:
            return await say("That name is taken. Pick another")
        if cmd == "addmega":
            email, pw = a[1], a[2]
            try:
                await m.delete()  # remove the password from the chat
            except Exception:
                pass
            await run("rclone", "config", "create", name, "mega", "user", email, "pass", pw)
            STORAGE["at"] = 0
            await say(f"MEGA account {name}: connected. {await backup()}")
        else:
            await send_signin(m.chat.id, name, name)
    except IndexError:
        await say("Check the command. See /help")
    except Exception as e:
        await say(f"⚠️ {friendly(e)}")


@app.on_message(mine & (filters.media | filters.text))
async def incoming(_, m):
    if m.via_bot and m.reply_markup:  # a result picked from live search: open that file right away
        try:
            url = m.reply_markup.inline_keyboard[0][0].url or ""
            mt = re.search(r"start=f(\d+)", url)
            row = await asyncio.to_thread(idx_get, int(mt.group(1))) if mt else None
            if row:
                text, kb = await file_screen(join(row[0], row[1]))
                try:
                    await m.delete()
                except Exception:
                    pass
                return await app.send_message(m.chat.id, text, reply_markup=kb)
        except Exception as e:
            log.error("via-bot open failed: %s", str(e)[-150:])
        return
    if m.text in SHORT:
        ask.pop(m.chat.id, None)
        text, kb = await screen(SHORT[m.text], m.chat.id)
        return await m.reply(text, reply_markup=kb)
    if m.text and m.chat.id in ask and not m.text.startswith("/"):
        kind, data = ask.pop(m.chat.id)
        if kind != "link":
            return await handle_ask(m, kind, data)
    doc = m.document
    if doc and (doc.file_name or "").lower().endswith(".torrent"):
        return await choose(m, ("torrentmsg", m)) if TORRENT else await m.reply(TORRENT_OFF)
    if m.text and m.text.startswith("magnet:"):
        return await choose(m, ("torrent", m.text.strip())) if TORRENT else await m.reply(TORRENT_OFF)
    if m.text and urllib.parse.urlparse(m.text.strip()).hostname in SITES and " " not in m.text.strip():
        try:
            return await ytmenu(m, m.text.strip())
        except Exception as e:
            return await m.reply(f"⚠️ {friendly(e)}")
    if m.text and m.chat.id in waiting and "code=" in m.text:
        return await finish_drive(m)
    if m.media:
        return await choose(m, ("msg", m))
    link = TG_LINK.match(m.text)
    if link:
        private, chat, num = link.groups()
        try:
            src = await app.get_messages(int("-100" + chat) if private else chat, int(num))
        except Exception as e:
            return await m.reply(f"Can't open it. Is the bot in that channel?\n{esc(e)}")
        if not src or src.empty or not src.media:
            return await m.reply("No file found at that link")
        if src.has_protected_content or src.chat.has_protected_content:
            return await m.reply("That content is protected from saving")
        return await choose(m, ("msg", src))
    links = [x.strip() for x in m.text.splitlines() if x.strip().startswith(("http://", "https://"))]
    if len(links) > 1:
        return await choose(m, ("urls", links[:20]))
    if m.text.startswith(("http://", "https://")):
        return await choose(m, ("url", m.text.strip()))
    await m.reply("See /help")


@app.on_callback_query(filters.user(OWNER))
async def picked(_, q):
    key, now = (q.message.id, q.data), time.time()
    if now - LAST.get(key, 0) < 0.7:
        return await q.answer()
    if len(LAST) > 500:
        LAST.clear()
    LAST[key] = now
    if q.data.startswith("~"):
        return await ui(q)
    if q.data in ("del", "keep"):
        path = deletes.pop(q.message.id, None)
        if not path or q.data == "keep":
            return await q.message.edit("Nothing deleted")
        return await add(q.message, f"delete {path}", lambda: run("rclone", "deletefile", "--", path), card=q.message)
    if q.data[:2] in ("q:", "c:", "m:"):
        st = pending.get(q.message.id)
        if not st or "yt" not in st:
            return await q.answer("Expired. Send it again", show_alert=True)
        kind, val = q.data[0], q.data[2:]
        if kind == "q" and val == "mp3":
            pending.pop(q.message.id)
            await q.message.edit("Quality: MP3")
            return await choose(q.message, ("yt", st["yt"], ["-x", "--audio-format", "mp3"]))
        if kind == "q":
            st["h"] = val
            top = max((h for h, _ in st["fmts"] if val == "best" or h <= int(val)), default=0)
            codecs = sorted({c for h, c in st["fmts"] if h == top and c})
            if not codecs:
                st["codec"] = "any"
                return await q.message.edit("Step 3: pick a container", reply_markup=container_kb("any"))
            rows = [[Btn(CODECS[c][0], f"c:{c}")] for c in codecs] + [[Btn("Any", "c:any")]]
            return await q.message.edit("Step 2: pick a codec\nH.264 plays everywhere. VP9 and AV1 are smaller.",
                                        reply_markup=Kb(rows))
        if kind == "c":
            st["codec"] = val
            return await q.message.edit("Step 3: pick a container\nMP4 plays inside Telegram.",
                                        reply_markup=container_kb(val))
        st["ext"] = val
        pending.pop(q.message.id)
        await q.message.edit(f"Video: {st['h'] if st['h'] == 'best' else st['h'] + 'p'}, "
                             f"{CODECS[st['codec']][0] if st['codec'] != 'any' else 'any codec'}, {val}")
        return await choose(q.message, ("yt", st["yt"], yt_args(st)))
    if q.data.startswith("r:"):
        st = pending.pop(q.message.id, None)
        if not st or "res" not in st:
            return await q.answer("Expired. Search again", show_alert=True)
        await q.message.edit("Chosen result " + str(int(q.data[2:]) + 1))
        return await choose(q.message, ("torrent", st["res"][int(q.data[2:])]))
    if q.data == "cancel":
        pending.pop(q.message.id, None)
        return await q.message.edit("Cancelled")
    st = pending.get(q.message.id)
    if not st:
        return await q.answer("Expired. Send it again", show_alert=True)
    if q.data == "go":
        if not st["sel"]:
            return await q.answer("Pick at least one", show_alert=True)
        pending.pop(q.message.id)
        dests = [d for d in st["opts"] if d in st["sel"]]
        return await add(q.message, f"{'🧪 Test · ' if st['ops']['enc'] and st['ops']['enc'].get('test') else ''}{describe(st['src'])} → {', '.join(label(d) for d in dests)}",
                         lambda: transfer(st["src"], dests, q.message, st["ops"]), card=q.message,
                         meta={"type": "transfer", "source": describe(st["src"]), "dest": ", ".join(label(d) for d in dests)})
    st["sel"] ^= {q.data}
    await q.message.edit(review_text(st), reply_markup=dest_kb(st))
    await q.answer()


async def main():
    await restore()
    await app.start()
    await app.set_bot_commands([BotCommand("menu", "Open the main menu")])
    workers = [asyncio.create_task(worker()) for _ in range(4)] + [asyncio.create_task(monitor()), asyncio.create_task(scheduler())]
    await remote_types()
    BOT["name"] = (await app.get_me()).username or ""
    IDX["count"] = await asyncio.to_thread(idx_count)
    IDX["last"] = os.path.getmtime(INDEX_DB) if IDX["count"] and os.path.exists(INDEX_DB) else 0
    asyncio.create_task(build_index())
    asyncio.create_task(storage_info())
    print("Bot started")
    await idle()
    for w in workers:
        w.cancel()
    await app.stop()

loop.run_until_complete(main())
