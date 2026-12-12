import asyncio, contextvars, datetime, shlex, signal, time, xml.etree.ElementTree as ET, itertools, json, os, re, shutil, tempfile, urllib.parse, urllib.request

loop = asyncio.new_event_loop()
asyncio.set_event_loop(loop)

from pyrogram import Client, filters, idle, utils
from pyrogram.types import BotCommand, InlineKeyboardButton as Btn, InlineKeyboardMarkup as Kb

utils.MIN_CHANNEL_ID = -1009999999999  # allow newer channel IDs

OWNER = int(os.environ["USER_ID"])
DUMP = int(os.environ["DUMP_ID"])
app = Client("filebot", api_id=int(os.environ["API_ID"]), api_hash=os.environ["API_HASH"],
             bot_token=os.environ["BOT_TOKEN"])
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


async def run(*cmd):
    p = await asyncio.create_subprocess_exec(
        *cmd, stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.STDOUT)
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


def progress_text(st):
    done, total = st.get("bytes", 0), st["totalBytes"]
    eta = st.get("eta")
    return (f"{done * 100 // total}% · {human(done)} / {human(total)}\n{human(st.get('speed', 0))}/s"
            + (f" · ETA {int(eta)}s" if eta else "")
            + f"\nFiles {st.get('transfers', 0)}/{st.get('totalTransfers', 0)}")


class Status:
    """One message that is edited with progress, at most every 3 seconds."""
    def __init__(self, msg, title):
        self.msg, self.title, self.sent, self.m = msg, title, 0, None

    async def set(self, text, force=False):
        if not force and time.time() - self.sent < 3:
            return
        self.sent = time.time()
        try:
            if self.m:
                await self.m.edit(f"{self.title}\n{text}")
            else:
                self.m = await self.msg.reply(f"{self.title}\n{text}")
        except Exception:
            pass


async def rclone(sub, *paths, status=None):
    p = await asyncio.create_subprocess_exec(
        "rclone", sub, "--use-json-log", "--stats", "3s", "--", *paths,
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
                await status.set(t[10:].strip())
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
            await status.set(f"Downloading from Telegram: {c * 100 // t}%")
        await app.download_media(value, file_name=folder + "/", progress=prog)


async def deliver(folder, dest, status):
    files = sorted(os.path.join(r, f) for r, _, fs in os.walk(folder) for f in fs)
    if not files:
        raise RuntimeError("Nothing was downloaded")
    if dest != "tg":
        await rclone("copy", folder, dest, status=status)
        return
    for i, path in enumerate(files, 1):
        if os.path.getsize(path) > 2_000_000_000:
            raise RuntimeError(f"Over 2 GB: {os.path.basename(path)}")
        rel = os.path.relpath(path, folder)

        async def prog(c, t, i=i, rel=rel):
            await status.set(f"Uploading {i}/{len(files)}: {rel}\n{c * 100 // t}%")
        await app.send_document(DUMP, path, caption=rel if os.sep in rel else None, progress=prog)


async def transfer(source, dests, msg):
    folder = tempfile.mkdtemp()
    try:
        status = Status(msg, "Transfer")
        await fetch(source, folder, status)
        results = []
        for d in dests:
            try:
                await deliver(folder, d, status)
                results.append(f"✅ {'Telegram' if d == 'tg' else d}")
            except Exception as e:
                results.append(f"❌ {'Telegram' if d == 'tg' else d}: {str(e)[-150:]}")
        await msg.reply("\n".join(results))
        if not any(r.startswith("✅") for r in results):
            raise RuntimeError("All destinations failed")
    finally:
        shutil.rmtree(folder, ignore_errors=True)


async def worker():
    while True:
        tid, make, msg = await queue.get()
        t = tasks[tid]
        if t["state"] == "cancelled":
            continue
        t["state"] = "running"
        await msg.reply(f"Task {tid} started")
        cur.set(tid)
        t["job"] = asyncio.create_task(make())
        try:
            await t["job"]
            t["state"] = "done"
        except asyncio.CancelledError:
            t["state"] = "cancelled"
        except Exception as e:
            t["state"] = "failed"
            await msg.reply(f"Error: {str(e)[-1000:]}")
        await msg.reply(f"Task {tid} {t['state']}")


async def add(msg, name, make):
    tid = next(ids)
    tasks[tid] = {"name": name, "state": "queued", "job": None}
    await queue.put((tid, make, msg))
    await msg.reply(f"Task {tid} queued. /cancel {tid} to stop")


def dest_kb(st):
    rows = [[Btn(("✅ " if d in st["sel"] else "⬜ ") + ("Telegram" if d == "tg" else d), d)]
            for d in st["opts"]]
    return Kb(rows + [[Btn("▶ Start", "go"), Btn("✖ Cancel", "cancel")]])


async def ytmenu(m, url):
    await m.reply("Checking the link...")
    try:
        out = await asyncio.wait_for(run("yt-dlp", "-J", "--no-playlist", "--socket-timeout", "20",
                                         "--retries", "2", *cookie_args(), "--", url), 90)
    except asyncio.TimeoutError:
        return await m.reply("Timed out after 90 seconds. The site may be blocking Colab. "
                             "Try the full post address, or add a cookies.txt file")
    info = jparse(out)
    fmts = [(f["height"], family(f.get("vcodec"))) for f in info.get("formats", [])
            if f.get("height") and f.get("vcodec") != "none"]
    hs = sorted({h for h, _ in fmts}, reverse=True)[:5]
    rows = [[Btn(f"{h}p", f"q:{h}")] for h in hs] + [[Btn("Best", "q:best"), Btn("🎵 MP3", "q:mp3")]]
    menu = await m.reply(f"{str(info.get('title', 'Video'))[:80]}\nStep 1: pick a resolution", reply_markup=Kb(rows), quote=True)
    pending[menu.id] = {"yt": url, "fmts": fmts}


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


async def choose(msg, source):
    remotes = (await run("rclone", "listremotes")).split()
    st = {"src": source, "opts": ["tg"] + remotes, "sel": set()}
    menu = await msg.reply("Tick one or more destinations, then press Start:",
                           reply_markup=dest_kb(st), quote=True)
    pending[menu.id] = st


@app.on_message(mine & filters.command(["start", "help"]))
async def help_(_, m):
    await m.reply("Send a file, a direct link or a t.me link.\nSeveral links (one per line) run as a batch.\n/yt URL\n/remotes\n"
                  "/ls remote:folder\n/search remote: word\n/get remote:file\n"
                  "/copy source:path dest:path\n/move remote:file remote:folder\n/rename remote:file newname\n/delete remote:file\n/addmega name email password\n/addgdrive name\n/removeremote name\n/tasks\n/pause ID\n/resume ID\n/cancel ID\n/torrents\n/tsearch words")


@app.on_message(mine & filters.command(["remotes", "ls", "search", "get", "copy", "move", "rename", "delete", "yt", "pause", "resume", "torrents", "tsearch", "tasks", "cancel"]))
async def commands(_, m):
    try:
        text = m.text.translate({0x201C: '"', 0x201D: '"', 0x2018: "'", 0x2019: "'"})
        cmd, *a = shlex.split(text)
        cmd = cmd.lstrip("/").split("@")[0].lower()
    except ValueError:
        return await m.reply('Check your quotes. Example: /get "gdrive:My Folder"')
    if cmd in ("get", "ls", "delete") and a:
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
            await m.reply(await run("rclone", "listremotes") or "None configured")
        elif cmd == "ls":
            await m.reply((await run("rclone", "lsf", "--", a[0]))[:3500] or "Empty")
        elif cmd == "search":
            out = await run("rclone", "lsf", "-R", "--files-only", "--ignore-case", "--include", f"*{a[1]}*", "--", a[0])
            await m.reply(out[:3500] or "No matches")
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
            menu = await m.reply(f"Delete {a[0]}?", reply_markup=Kb(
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
            await m.reply("\n".join(f"{i}: {t['state']} - {t['name']}" for i, t in tasks.items()
                                    if t["name"].startswith("torrent")) or "No torrent tasks")
        elif cmd == "tsearch":
            if not (TORRENT and TORZNAB):
                return await m.reply("Torrent search needs ENABLE_TORRENT=1 and TORZNAB_URL (your own Jackett or Prowlarr link). " + TORRENT_OFF)
            res = await asyncio.to_thread(torznab, " ".join(a))
            if not res:
                return await m.reply("No results")
            lines = [f"{i + 1}. {r[0][:70]} · {human(r[1])} · seeders {r[2]}" for i, r in enumerate(res)]
            btns = [Btn(str(i + 1), f"r:{i}") for i in range(len(res))]
            menu = await m.reply("\n".join(lines), reply_markup=Kb([btns[:4], btns[4:]] if btns[4:] else [btns]))
            pending[menu.id] = {"res": [r[3] for r in res]}
        elif cmd == "tasks":
            await m.reply("\n".join(f"{i}: {t['state']} - {t['name']}"
                                    for i, t in list(tasks.items())[-20:]) or "No tasks")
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
        await m.reply(f"Error: {str(e)[-1000:]}")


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
            await say("1. Open this link and sign in.\n2. The next page will fail to load. That is normal.\n"
                      "3. Copy the full address from the address bar and send it here.\n\n"
                      "https://accounts.google.com/o/oauth2/auth?" + q)
    except IndexError:
        await say("Check the command. See /help")
    except Exception as e:
        await say(f"Error: {str(e)[-300:]}")


@app.on_message(mine & (filters.media | filters.text))
async def incoming(_, m):
    doc = m.document
    if doc and (doc.file_name or "").lower().endswith(".torrent"):
        return await choose(m, ("torrentmsg", m)) if TORRENT else await m.reply(TORRENT_OFF)
    if m.text and m.text.startswith("magnet:"):
        return await choose(m, ("torrent", m.text.strip())) if TORRENT else await m.reply(TORRENT_OFF)
    if m.text and urllib.parse.urlparse(m.text.strip()).hostname in SITES and " " not in m.text.strip():
        try:
            return await ytmenu(m, m.text.strip())
        except Exception as e:
            return await m.reply(f"Error: {str(e)[-400:]}")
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
            return await app.send_message(m.chat.id, f"Sign-in failed: {str(e)[-300:]}")
    if m.media:
        return await choose(m, ("msg", m))
    link = TG_LINK.match(m.text)
    if link:
        private, chat, num = link.groups()
        try:
            src = await app.get_messages(int("-100" + chat) if private else chat, int(num))
        except Exception as e:
            return await m.reply(f"Can't open it. Is the bot in that channel?\n{e}")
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
    if q.data in ("del", "keep"):
        path = deletes.pop(q.message.id, None)
        if not path or q.data == "keep":
            return await q.message.edit("Nothing deleted")
        await q.message.edit(f"Deleting {path}")
        return await add(q.message, f"delete {path}", lambda: run("rclone", "deletefile", "--", path))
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
        await q.message.edit("Destinations: " + ", ".join("Telegram" if d == "tg" else d for d in dests))
        return await add(q.message, f"{st['src'][0]} -> {len(dests)} destination(s)",
                         lambda: transfer(st["src"], dests, q.message))
    st["sel"] ^= {q.data}
    await q.message.edit_reply_markup(dest_kb(st))
    await q.answer()


async def main():
    await restore()
    await app.start()
    await app.set_bot_commands([BotCommand(c, d) for c, d in [
        ("search", "Find a file: gdrive: word"), ("ls", "List a folder"),
        ("get", "Fetch a cloud file"), ("copy", "Copy a file"), ("move", "Move a file"),
        ("rename", "Rename a file"), ("delete", "Delete a file"), ("yt", "Download a video"),
        ("addmega", "Connect MEGA"), ("addgdrive", "Connect Google Drive"),
        ("removeremote", "Disconnect an account"), ("remotes", "Connected clouds"), ("tasks", "Task status"), ("cancel", "Stop a task"),
        ("help", "All commands")]])
    job = asyncio.create_task(worker())
    print("Bot started")
    await idle()
    job.cancel()
    await app.stop()

loop.run_until_complete(main())
