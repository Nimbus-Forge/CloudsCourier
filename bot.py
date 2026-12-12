import asyncio, datetime, itertools, json, os, re, shutil, tempfile, urllib.parse, urllib.request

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

ids = itertools.count(1)
queue = asyncio.Queue()
tasks = {}    # id -> {"name", "state", "job"}
pending = {}  # menu message id -> source
deletes = {}  # menu message id -> cloud path


async def run(*cmd):
    p = await asyncio.create_subprocess_exec(
        *cmd, stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.STDOUT)
    try:
        out = (await p.communicate())[0].decode(errors="replace")
    finally:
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


async def fetch(source, folder):
    kind, value = source
    if kind == "url":
        await run("aria2c", "-x8", "-d", folder, "--", value)
    elif kind == "yt":
        await run("yt-dlp", "-o", f"{folder}/%(title).100s.%(ext)s", "--", value)
    elif kind == "cloud":
        await run("rclone", "copy", "--", value, folder)
    else:  # a Telegram message
        await app.download_media(value, file_name=folder + "/")


async def deliver(folder, dest):
    files = [os.path.join(r, f) for r, _, fs in os.walk(folder) for f in fs]
    if not files:
        raise RuntimeError("Nothing was downloaded")
    if dest != "tg":
        await run("rclone", "copy", folder, dest)
        return
    for path in files:
        if os.path.getsize(path) > 2_000_000_000:
            raise RuntimeError(f"Over 2 GB: {os.path.basename(path)}")
        await app.send_document(DUMP, path)


async def transfer(source, dests, msg):
    folder = tempfile.mkdtemp()
    try:
        await fetch(source, folder)
        results = []
        for d in dests:
            try:
                await deliver(folder, d)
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
    return Kb(rows + [[Btn("▶ Start", "go")]])


async def choose(msg, source):
    remotes = (await run("rclone", "listremotes")).split()
    st = {"src": source, "opts": ["tg"] + remotes, "sel": set()}
    menu = await msg.reply("Tick one or more destinations, then press Start:",
                           reply_markup=dest_kb(st), quote=True)
    pending[menu.id] = st


@app.on_message(mine & filters.command(["start", "help"]))
async def help_(_, m):
    await m.reply("Send a file, a direct link or a t.me link.\n/yt URL\n/remotes\n"
                  "/ls remote:folder\n/search remote: word\n/get remote:file\n"
                  "/copy source:path dest:path\n/move remote:file remote:folder\n/rename remote:file newname\n/delete remote:file\n/addmega name email password\n/addgdrive name\n/removeremote name\n/tasks\n/cancel ID")


@app.on_message(mine & filters.command(["remotes", "ls", "search", "get", "copy", "move", "rename", "delete", "yt", "tasks", "cancel"]))
async def commands(_, m):
    cmd, *a = m.command
    try:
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
            await choose(m, ("yt", a[0]))
        elif cmd == "copy":
            src, dst = a[0], a[1]
            await add(m, f"copy {src}", lambda: run("rclone", "copy", "--", src, dst))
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
        elif cmd == "tasks":
            await m.reply("\n".join(f"{i}: {t['state']} - {t['name']}"
                                    for i, t in list(tasks.items())[-20:]) or "No tasks")
        elif cmd == "cancel":
            t = tasks[int(a[0])]
            if t["state"] == "running":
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
