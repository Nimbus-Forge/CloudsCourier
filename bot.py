import asyncio, contextvars, datetime, shlex, signal, time, xml.etree.ElementTree as ET, html, itertools, json, logging, os, re, shutil, tempfile, urllib.parse, urllib.request

loop = asyncio.new_event_loop()
asyncio.set_event_loop(loop)

from pyrogram import Client, filters, idle, utils
from pyrogram.enums import ParseMode
from pyrogram.types import BotCommand, InlineKeyboardButton as Btn, InlineKeyboardMarkup as Kb, ReplyKeyboardMarkup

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
STARTED = time.time()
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
        *cmd, stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.STDOUT,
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
    m = re.search(r"(\d+(?:\.\d+)?)%", t)
    return (f"{bar(float(m.group(1)))} <b>{float(m.group(1)):.0f}%</b>\n" if m else "") + \
        f"<code>{esc(t[10:].strip()[:90])}</code>"


def progress_text(st):
    done, total = st.get("bytes", 0), st["totalBytes"]
    pct, eta = done * 100 // total, st.get("eta")
    return (f"{bar(pct)} <b>{pct}%</b>\n{human(done)} of {human(total)}\n⚡ {human(st.get('speed', 0))}/s"
            + (f" · ⏱ {int(eta)}s left" if eta else "")
            + f"\n📄 {st.get('transfers', 0)} of {st.get('totalTransfers', 0)} files")


class Status:
    """Shows progress on the task card, edited in place at most every 3 seconds."""
    def __init__(self, msg, title):
        self.msg, self.title, self.sent, self.m = msg, title, 0, None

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
        "rclone", sub, "--use-json-log", "--stats", "3s", *flags,
        *(["--bwlimit", BW] if BW else []), "--", *paths,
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
                await status.set(progress_text(st))
            elif o.get("level") in ("error", "critical"):
                errors.append(o.get("msg", ""))
        await p.wait()
    finally:
        track(p, False)
        if p.returncode is None:
            p.kill()
    if p.returncode:
        raise RuntimeError("\n".join(errors)[-800:] or "rclone failed")


async def ytdlp(url, folder, args, status):
    p = await asyncio.create_subprocess_exec(
        "yt-dlp", "--newline", "--no-playlist", *cookie_args(), *args, "-o", f"{folder}/%(title).100s.%(ext)s", "--", url,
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


async def backup():
    if not PASS:
        return "Not backed up: add the CONF_PASS secret"
    await run("openssl", "enc", "-aes-256-cbc", "-pbkdf2", "-salt", "-pass", "env:CONF_PASS",
              "-in", CONF, "-out", "/tmp/r.enc")
    await run("rclone", "copyto", "/tmp/r.enc", BACKUP)
    return "Backup saved (encrypted)"


async def restore():
    if not PASS:
        return
    try:
        await run("rclone", "copyto", BACKUP, "/tmp/r.enc")
        await run("openssl", "enc", "-d", "-aes-256-cbc", "-pbkdf2", "-pass", "env:CONF_PASS",
                  "-in", "/tmp/r.enc", "-out", "/tmp/r.conf")
        shutil.copy("/tmp/r.conf", CONF)
        print("Accounts restored from backup")
    except Exception as e:
        print("No backup restored:", str(e)[-200:])


def exchange(code):
    data = urllib.parse.urlencode({"code": code, "client_id": CID, "client_secret": CSEC,
                                   "redirect_uri": REDIRECT, "grant_type": "authorization_code"}).encode()
    with urllib.request.urlopen("https://oauth2.googleapis.com/token", data, timeout=30) as r:
        t = json.load(r)
    exp = datetime.datetime.now(datetime.timezone.utc) + datetime.timedelta(seconds=t["expires_in"])
    return json.dumps({"access_token": t["access_token"], "token_type": "Bearer",
                       "refresh_token": t["refresh_token"], "expiry": exp.strftime("%Y-%m-%dT%H:%M:%SZ")})


async def fetch(source, folder, status):
    kind, value, *extra = source
    if kind == "url":
        await status.set("Downloading...", True)
        await run("aria2c", "-x8", "-d", folder, "--", value)
    elif kind == "urls":
        for i, u in enumerate(value, 1):
            await status.set(f"Downloading link {i} of {len(value)}", True)
            await run("aria2c", "-x8", "-d", folder, "--", u)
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
        await rclone("copy", value, target, status=status)
    else:  # a Telegram message
        async def prog(c, t):
            await status.set(f"⬇️ <b>Downloading</b>\n{bar(c * 100 // t)} {c * 100 // t}%")
        await app.download_media(value, file_name=folder + "/", progress=prog)


ARCH = (".zip", ".rar", ".7z", ".tar", ".gz", ".tgz", ".bz2", ".xz")
VID = (".mp4", ".mkv", ".avi", ".mov", ".webm", ".m4v", ".flv", ".ts")
AUD = (".mp3", ".m4a", ".flac", ".wav", ".ogg", ".opus", ".aac")


def files_in(folder):
    return sorted(os.path.join(r, f) for r, _, fs in os.walk(folder) for f in fs)


def label(d):
    return "Telegram" if d == "tg" else d


async def process(folder, ops, status):
    if ops["ex"]:
        for _ in range(3):
            found = [f for f in files_in(folder) if f.lower().endswith(ARCH)]
            if not found:
                break
            for p in found:
                await status.set(f"📦 Extracting {esc(os.path.basename(p))}", True)
                await run("7z", "x", "-y", f"-o{os.path.splitext(p)[0]}", f"-p{ops['pw'] or ''}", "--", p)
                os.remove(p)
    if ops["cv"] and not ops["mp3"]:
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
    if dest != "tg":
        await rclone("copy", folder, dest, status=status)
        await rclone("check", folder, dest, flags=("--size-only", "--one-way"))
        return " · verified"
    tmp = tempfile.mkdtemp()
    try:
        for i, path in enumerate(files, 1):
            if os.path.getsize(path) > 2_000_000_000:
                raise RuntimeError(f"Over 2 GB: {os.path.basename(path)}. Turn on ✂️ Split in Options")
            rel = os.path.relpath(path, folder)
            caption = ops.get("cap") or (rel if os.sep in rel else None)

            async def prog(c, t, i=i, rel=rel):
                await status.set(f"⬆️ <b>Uploading</b> {i} of {len(files)}\n<code>{esc(rel)}</code>\n{bar(c * 100 // t)} {c * 100 // t}%")
            if path.lower().endswith(".mp4"):
                dur, w, h = await probe(path)
                await app.send_video(DUMP, path, caption=caption, duration=dur, width=w, height=h,
                                     thumb=await thumb(path, tmp), supports_streaming=True, progress=prog)
            else:
                await app.send_document(DUMP, path, caption=caption, progress=prog)
    finally:
        shutil.rmtree(tmp, ignore_errors=True)
    return ""


async def transfer(source, dests, msg, ops):
    folder = tempfile.mkdtemp()
    try:
        status = Status(msg, "Transfer")
        await fetch(source, folder, status)
        await process(folder, ops, status)
        results, all_ok = [], True
        for d in dests:
            try:
                results.append(f"✅ <b>{label(d)}</b>{await deliver(folder, d, status, ops)}")
            except Exception as e:
                all_ok = False
                results.append(f"❌ <b>{label(d)}</b> · {friendly(e)}")
        if ops["del"] and source[0] == "cloud":
            if not all_ok:
                results.append("ℹ️ Source kept because a destination failed")
            else:
                try:
                    info = jparse(await run("rclone", "lsjson", "--stat", "--", source[1]))
                    if info.get("IsDir"):
                        results.append("ℹ️ Source kept (folders are never auto-deleted)")
                    else:
                        await run("rclone", "deletefile", "--", source[1])
                        results.append("🗑 Source deleted")
                except Exception as e:
                    results.append(f"ℹ️ Source not deleted · {friendly(e)}")
        set_result("📦 <b>Delivery</b>\n" + "\n".join(results))
        if not any(r.startswith("✅") for r in results):
            raise RuntimeError("All destinations failed")
    finally:
        shutil.rmtree(folder, ignore_errors=True)


STATE = {"queued": "Queued", "running": "Running", "paused": "Paused", "done": "Finished",
         "failed": "Failed", "cancelled": "Cancelled"}


def card_text(i, t, body=None):
    parts = [f"{ICON[t['state']]} <b>Task {i}</b> · {STATE[t['state']]}\n<code>{esc(t['name'])[:120]}</code>"]
    if body:
        parts.append(body)
    if t.get("result"):
        parts.append(t["result"])
    if t.get("error") and t["state"] == "failed":
        parts.append("⚠️ " + friendly(t["error"]))
    return "\n\n".join(parts)


async def refresh(tid, body=None):
    t = tasks.get(tid)
    if t and t.get("card"):
        try:
            await t["card"].edit(card_text(tid, t, body), reply_markup=task_kb(tid, t))
        except Exception:
            pass


async def worker():
    while True:
        tid, make, msg = await queue.get()
        t = tasks.get(tid)
        if not t:
            continue
        if t["state"] == "cancelled":
            await refresh(tid)
            continue
        t["state"] = "running"
        log.info("task %s started: %s", tid, t["name"])
        await refresh(tid, "<i>Starting…</i>")
        cur.set(tid)
        for attempt in range(RETRIES + 1):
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
                if attempt < RETRIES:
                    await refresh(tid, f"⚠️ Failed, trying again ({attempt + 1}/{RETRIES})")
                    await asyncio.sleep(5)
                    t["state"] = "running"
        log.info("task %s %s", tid, t["state"])
        await refresh(tid)
        if t["state"] in ("done", "failed"):
            await msg.reply(f"{ICON[t['state']]} <b>{STATE[t['state']]}</b> · <code>{esc(t['name'][:60])}</code>")


async def add(msg, name, make, card=None):
    tid = next(ids)
    t = tasks[tid] = {"name": name, "state": "queued", "job": None, "make": make, "msg": msg,
                      "time": time.strftime("%d %b %H:%M")}
    text, kb = card_text(tid, t, "<i>Waiting in line…</i>"), task_kb(tid, t)
    t["card"] = await card.edit(text, reply_markup=kb) if card else await msg.reply(text, reply_markup=kb)
    await queue.put((tid, make, msg))


def new_ops(**kw):
    return {"ex": False, "ar": False, "cv": False, "mp3": False, "sp": False, "del": False,
            "pw": None, "cap": None, **kw}


OPS = [("ex", "📦 Extract archives"), ("ar", "📚 Zip everything"), ("cv", "🗜 Compress video"),
       ("mp3", "🎵 Convert to MP3"), ("sp", "✂️ Split over 1.9 GB"), ("del", "🗑 Delete source after")]


def active(o):
    return sum(1 for k in ("ex", "ar", "cv", "mp3", "sp", "del") if o[k]) + bool(o["pw"]) + bool(o["cap"])


def dest_kb(st):
    rows = [[Btn(("✅ " if d in st["sel"] else "⬜ ") + label(d), d)] for d in st["opts"]]
    n = active(st["ops"])
    rows.append([Btn("🛠 Options" + (f" ({n})" if n else ""), "~o:open")])
    return Kb(rows + [[Btn("▶ Start", "go"), Btn("✖ Cancel", "cancel")]])


def ops_kb(st):
    o = st["ops"]
    rows = [[Btn(("✅ " if o[k] else "⬜ ") + text, f"~o:{k}")] for k, text in OPS
            if k != "del" or st["src"][0] == "cloud"]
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


async def choose(msg, source, preset=None):
    remotes = (await run("rclone", "listremotes")).split()
    st = {"src": source, "opts": ["tg"] + remotes, "sel": set(), "ops": new_ops(**(preset or {}))}
    menu = await msg.reply(f"📤 <b>Send</b>\n{esc(describe(source))}\n{DIV}\n<i>Pick one or more destinations:</i>",
                           reply_markup=dest_kb(st), quote=True)
    pending[menu.id] = st


paths = {}
ask = {}
GREET = {"name": "there"}
ICON = {"queued": "⏳", "running": "🟢", "paused": "⏸", "done": "✅", "failed": "❌", "cancelled": "🚫"}
SHORT = {"🏠 Menu": "home", "☁️ Clouds": "clouds", "🔎 Search": "search", "📋 Tasks": "tasks"}
HELP = ("❓ <b>Help</b>\n" + DIV + "\n"
        "📥 Send a file, a link or a t.me link, then pick where it goes.\n"
        "📚 Several links, one per line, run as a batch.\n\n"
        "🔎 <b>Search</b> <code>report ext:pdf min:10m</code>\n"
        "📁 Paths with spaces need no quotes: <code>/copy gdrive:My Folder mega1:</code>\n\n"
        "<b>Commands</b>\n/menu /status /tasks /logs\n/ls /get /copy /move /rename /delete /mkdir\n"
        "/link /dupes /sync /search /yt\n/pause /resume /cancel /retry\n/addmega /addgdrive /removeremote /remotes")
HOME_ROW = [Btn("🏠 Home", "~h:home")]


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


async def storage_text():
    remotes = (await run("rclone", "listremotes")).split()

    async def one(r):
        try:
            d = jparse(await asyncio.wait_for(run("rclone", "about", "--json", "--", r), 30))
            used, total = d.get("used") or 0, d.get("total")
            if total:
                p = used * 100 // total
                return f"☁️ <b>{esc(r.rstrip(':'))}</b>\n{bar(p)} {p}% · {human(used)} of {human(total)}"
            return f"☁️ <b>{esc(r.rstrip(':'))}</b> · {human(used)} used"
        except Exception:
            return f"☁️ <b>{esc(r.rstrip(':'))}</b> · storage info not available"
    return "\n".join(await asyncio.gather(*[one(r) for r in remotes])) or "No clouds connected"


def home_kb():
    return Kb([[Btn("☁️ Clouds", "~h:clouds"), Btn("🔎 Search", "~h:search")],
               [Btn("🎬 Videos", "~h:video"), Btn("📋 Tasks", "~h:tasks")],
               [Btn("📊 Status", "~h:status"), Btn("❓ Help", "~h:help")]])


async def screen(name, chat_id):
    n = lambda s: sum(1 for t in tasks.values() if t["state"] == s)
    if name == "home":
        try:
            remotes = " · ".join(r.rstrip(":") for r in (await run("rclone", "listremotes")).split()) or "none yet"
        except Exception:
            remotes = "unavailable"
        return (f"☁️ <b>Clouds Courier</b>\nHi {esc(GREET['name'])} 👋\n{DIV}\n"
                f"🟢 {n('running')} running · ⏳ {n('queued')} waiting\n☁️ {esc(remotes)}\n{DIV}\n"
                "<i>Send a file or a link to begin.</i>"), home_kb()
    if name == "clouds":
        remotes = (await run("rclone", "listremotes")).split()
        rows = [[Btn("☁️ " + r.rstrip(":"), f"~b:{pid(r)}")] for r in remotes]
        rows.append([Btn("📊 Storage", "~h:storage")] + HOME_ROW)
        return "☁️ <b>Your clouds</b>\n<i>Tap one to browse. Add more with /addmega or /addgdrive.</i>", Kb(rows)
    if name == "storage":
        return "📊 <b>Storage</b>\n" + DIV + "\n" + await storage_text(), Kb([[Btn("☁️ Clouds", "~h:clouds")] + HOME_ROW])
    if name == "search":
        ask[chat_id] = ("search", None)
        return ("🔎 <b>Search</b>\n<i>Send the words to look for. All your clouds are searched.</i>\n\n"
                "<code>holiday</code>\n<code>holiday ext:mp4 min:100m</code>\n<code>gdrive: report ext:pdf</code>"), Kb([HOME_ROW])
    if name == "video":
        return ("🎬 <b>Videos</b>\n<i>Paste a YouTube or Vimeo link, or use /yt link for other sites.</i>\n"
                "You will pick resolution, codec and container."), Kb([HOME_ROW])
    if name == "tasks":
        rows = [[Btn(f"{ICON[t['state']]} #{i} {t['name'][:28]}", f"~t:{i}")] for i, t in list(tasks.items())[-8:][::-1]]
        rows.append([Btn("🔄 Refresh", "~h:tasks")] + HOME_ROW)
        return ("📋 <b>Tasks</b>\n<i>Latest first. Tap one for controls.</i>" if tasks else "📋 <b>No tasks yet</b>"), Kb(rows)
    if name == "status":
        return (f"📊 <b>Status</b>\n{DIV}\n{sysinfo()}\n\n🟢 {n('running')} running · ⏳ {n('queued')} waiting · "
                f"❌ {n('failed')} failed\n{DIV}\n" + await storage_text()), Kb([[Btn("🔄 Refresh", "~h:status")] + HOME_ROW])
    return HELP, Kb([HOME_ROW])


async def flash(chat_id, text, secs=4):
    m = await app.send_message(chat_id, text)
    await asyncio.sleep(secs)
    try:
        await m.delete()
    except Exception:
        pass


async def folder_screen(path, page=0):
    items = jlist(await run("rclone", "lsjson", "--no-modtime", "--no-mimetype", "--", path))
    items.sort(key=lambda i: (not i["IsDir"], i["Name"].lower()))
    n, per = len(items), 8
    pages = max(1, -(-n // per))
    page = max(0, min(page, pages - 1))
    rows = []
    for it in items[page * per:(page + 1) * per]:
        text = ("📁 " if it["IsDir"] else icon_for(it["Name"]) + " ") + it["Name"][:36] + ("" if it["IsDir"] else f" · {human(it['Size'])}")
        rows.append([Btn(text, f"~b:{pid(join(path, it['Name']), it['IsDir'])}")])
    here, par = pid(path), parent(path)
    nav = [Btn("⬆ Up", f"~b:{pid(par)}") if par else Btn("☁️ Clouds", "~h:clouds")]
    if page > 0:
        nav.append(Btn("◀", f"~p:{here}:{page - 1}"))
    if page < pages - 1:
        nav.append(Btn("▶", f"~p:{here}:{page + 1}"))
    rows += [nav, [Btn("📤 Send this folder", f"~a:send:{here}"), Btn("📁 New folder", f"~a:mkdir:{here}")],
             [Btn("🔄 Refresh", f"~p:{here}:{page}")] + HOME_ROW]
    name = path.rstrip("/").rsplit("/", 1)[-1] if parent(path) else path.rstrip(":")
    return (f"📂 <b>{esc(name)}</b>\n<code>{esc(path)}</code>\n{n} item(s)" + (f" · page {page + 1} of {pages}" if pages > 1 else "")
            + ("\n<i>This folder is empty.</i>" if not n else "")), Kb(rows)


async def file_screen(path):
    info = jparse(await run("rclone", "lsjson", "--stat", "--", path))
    k, par = pid(path, False), parent(path)
    rows = [[Btn("📥 Send to…", f"~a:send:{k}"), Btn("🔗 Share link", f"~a:link:{k}")],
            [Btn("✏️ Rename", f"~a:ren:{k}"), Btn("🗑 Delete", f"~a:del:{k}")]]
    if info["Name"].lower().endswith(ARCH):
        rows.append([Btn("📦 Extract…", f"~a:ex:{k}")])
    rows.append([Btn("⬅ Back", f"~b:{pid(par)}") if par else Btn("☁️ Clouds", "~h:clouds")] + HOME_ROW)
    return (f"{icon_for(info['Name'])} <b>{esc(info['Name'])}</b>\n{DIV}\n📏 {human(info['Size'])}\n"
            f"🗓 {esc(info.get('ModTime', '')[:16].replace('T', ' '))}\n🏷 {esc(info.get('MimeType', '?'))}\n"
            f"📍 <code>{esc(par or path)}</code>"), Kb(rows)


async def do_search(m, text):
    remotes = (await run("rclone", "listremotes")).split()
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
    word = " ".join(words)
    if not (word or ext):
        return await m.reply("Type a word or a filter, such as <code>ext:pdf</code>")
    pat = f"*{word}*" + (f".{ext}" if ext else "")
    wait = await m.reply("🔎 <i>Searching your clouds…</i>")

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
    found = [x for part in await asyncio.gather(*[one(r) for r in (only or remotes)]) for x in part]
    if not found:
        return await wait.edit("🔎 <b>No matches</b>\n<i>Try fewer words or another filter.</i>", reply_markup=Kb([HOME_ROW]))
    rows = [[Btn(f"{icon_for(p)} {p.rsplit('/', 1)[-1][:32]} · {human(sz)}", f"~b:{pid(p, False)}")] for p, sz in found[:10]]
    await wait.edit(f"🔎 <b>{len(found)} result(s)</b>" + ("\n<i>Showing 10. Narrow the search to see others.</i>" if len(found) > 10 else ""),
                    reply_markup=Kb(rows + [HOME_ROW]))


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
    return Kb([row, [Btn("🔄 Refresh", f"~t:{i}"), Btn("📋 Tasks", "~h:tasks")]])


async def ui_inner(q):
    msg = q.message
    kind, _, rest = q.data[1:].partition(":")

    async def show(text, kb):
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
            await add(t["msg"], t["name"], t["make"])
            return "Retry queued"
        elif act == "d":
            if t["state"] in ("running", "paused"):
                return "Cancel it first"
            tasks.pop(i)
            return await show(*await screen("tasks", msg.chat.id))
        await asyncio.sleep(0.5)
        return await show(card_text(i, t), task_kb(i, t))
    if kind == "o":
        st = pending.get(msg.id)
        if not st or "ops" not in st:
            return "Expired. Send it again"
        head = "🛠 <b>Options</b>\n<i>Tick what should happen before delivery.</i>"
        if rest == "open":
            return await show(head, ops_kb(st))
        if rest == "back":
            return await show(f"📤 <b>Send</b>\n{esc(describe(st['src']))}\n{DIV}\n<i>Pick one or more destinations:</i>", dest_kb(st))
        if rest in ("pw", "cap"):
            ask[msg.chat.id] = (rest, msg.id)
            return await msg.reply("🔐 Send the password now. I will delete your message." if rest == "pw"
                                   else "✍️ Send the caption now.")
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
    last = 0
    while True:
        await asyncio.sleep(60)
        try:
            warn = []
            if shutil.disk_usage("/").free < 1_000_000_000:
                warn.append("Disk space is under 1 GB")
            if meminfo()["MemAvailable"] < 300_000_000:
                warn.append("Memory is under 300 MB")
            if warn and time.time() - last > 3600:
                last = time.time()
                await app.send_message(OWNER, "⚠️ " + esc("\n".join(warn)))
        except Exception as e:
            log.error("monitor: %s", e)


@app.on_message(mine & filters.command(["start", "help", "menu"]))
async def help_(_, m):
    ask.pop(m.chat.id, None)
    GREET["name"] = (m.from_user.first_name if m.from_user else None) or "there"
    await m.reply("👋 Ready. Use the buttons below or just send a file or link.", reply_markup=ReplyKeyboardMarkup(
        [["🏠 Menu", "☁️ Clouds"], ["🔎 Search", "📋 Tasks"]], resize_keyboard=True))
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
            await add(m, f"copy {src}", lambda: rclone("copy", src, dst, status=Status(m, "Copying")))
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
            if not (TORRENT and TORZNAB):
                return await m.reply("Torrent search needs ENABLE_TORRENT=1 and TORZNAB_URL (your own Jackett or Prowlarr link). " + TORRENT_OFF)
            res = await asyncio.to_thread(torznab, " ".join(a))
            if not res:
                return await m.reply("No results")
            lines = [esc(f"{i + 1}. {r[0][:70]} · {human(r[1])} · seeders {r[2]}") for i, r in enumerate(res)]
            btns = [Btn(str(i + 1), f"r:{i}") for i in range(len(res))]
            menu = await m.reply("\n".join(lines), reply_markup=Kb([btns[:4], btns[4:]] if btns[4:] else [btns]))
            pending[menu.id] = {"res": [r[3] for r in res]}
        elif cmd in ("tasks", "history", "status"):
            text, kb = await screen("status" if cmd == "status" else "tasks", m.chat.id)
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
            await add(m, f"sync {src}", lambda: rclone("copy", src, dst, status=Status(m, "Syncing"), flags=("--update",)))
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
            await say(f"MEGA account {name}: connected. {await backup()}")
        else:
            if not (CID and CSEC):
                return await say("Add GD_CLIENT_ID and GD_CLIENT_SECRET secrets first")
            waiting[m.chat.id] = name
            q = urllib.parse.urlencode({"client_id": CID, "redirect_uri": REDIRECT, "response_type": "code",
                                        "scope": "https://www.googleapis.com/auth/drive",
                                        "access_type": "offline", "prompt": "consent"})
            url = "https://accounts.google.com/o/oauth2/auth?" + q
            await say(f'🔐 <b>Connect Google Drive</b>\n1. <a href="{html.escape(url)}">Open this link</a> and sign in.\n'
                      "2. The next page fails to load. That is normal.\n3. Copy the full address from the address bar and send it here.")
    except IndexError:
        await say("Check the command. See /help")
    except Exception as e:
        await say(f"⚠️ {friendly(e)}")


@app.on_message(mine & (filters.media | filters.text))
async def incoming(_, m):
    if m.text in SHORT:
        ask.pop(m.chat.id, None)
        text, kb = await screen(SHORT[m.text], m.chat.id)
        return await m.reply(text, reply_markup=kb)
    if m.text and m.chat.id in ask and not m.text.startswith("/"):
        kind, data = ask.pop(m.chat.id)
        text = m.text.strip()
        try:
            if kind == "search":
                return await do_search(m, text)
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
                await app.edit_message_reply_markup(m.chat.id, data, ops_kb(st))
                return asyncio.create_task(flash(m.chat.id, "✅ Saved. Press ⬅ Back, then ▶ Start", 6))
            if kind == "rename":
                if "/" in text or ":" in text:
                    return await m.reply("Use a plain name, without / or :")
                dst = split(data)[0] + text
                return await add(m, f"rename {data}", lambda: run("rclone", "moveto", "--", data, dst))
            if kind == "mkdir":
                await run("rclone", "mkdir", "--", join(data, text))
                return await m.reply("✅ Folder created")
        except Exception as e:
            return await m.reply(f"⚠️ {friendly(e)}")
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
        name = waiting.pop(m.chat.id)
        code = urllib.parse.parse_qs(urllib.parse.urlparse(m.text.strip()).query).get("code", [""])[0]
        try:
            await m.delete()
        except Exception:
            pass
        try:
            token = await asyncio.to_thread(exchange, code)
            await run("rclone", "config", "create", name, "drive", "scope", "drive",
                      "client_id", CID, "client_secret", CSEC, "token", token)
            return await app.send_message(m.chat.id, f"Google Drive {name}: connected. {await backup()}")
        except Exception as e:
            return await app.send_message(m.chat.id, f"⚠️ Sign-in failed. {friendly(e)}")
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
        return await add(q.message, f"{describe(st['src'])} → {', '.join(label(d) for d in dests)}",
                         lambda: transfer(st["src"], dests, q.message, st["ops"]), card=q.message)
    st["sel"] ^= {q.data}
    await q.message.edit_reply_markup(dest_kb(st))
    await q.answer()


async def main():
    await restore()
    await app.start()
    await app.set_bot_commands([BotCommand(c, d) for c, d in [
        ("menu", "Open the main menu"), ("search", "Search your clouds"), ("tasks", "Your tasks"),
        ("status", "Server and storage status"), ("ls", "List a folder"), ("get", "Fetch a cloud file"),
        ("copy", "Copy a file"), ("move", "Move a file"), ("rename", "Rename a file"), ("delete", "Delete a file"),
        ("mkdir", "Create a folder"), ("link", "Get a share link"), ("dupes", "Find duplicates"),
        ("sync", "Copy new files"), ("yt", "Download a video"), ("addmega", "Connect MEGA"),
        ("addgdrive", "Connect Google Drive"), ("removeremote", "Disconnect an account"),
        ("logs", "Recent log lines"), ("help", "All commands")]])
    workers = [asyncio.create_task(worker()) for _ in range(MAX_TASKS)] + [asyncio.create_task(monitor())]
    print("Bot started")
    await idle()
    for w in workers:
        w.cancel()
    await app.stop()

loop.run_until_complete(main())
