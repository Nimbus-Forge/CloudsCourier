import asyncio, itertools, os, re, shutil, tempfile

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


async def transfer(source, dest):
    folder = tempfile.mkdtemp()
    try:
        await fetch(source, folder)
        await deliver(folder, dest)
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


async def choose(msg, source):
    remotes = (await run("rclone", "listremotes")).split()
    rows = [[Btn("Telegram", "tg")]] + [[Btn(r, r)] for r in remotes]
    menu = await msg.reply("Send to:", reply_markup=Kb(rows), quote=True)
    pending[menu.id] = source


@app.on_message(mine & filters.command(["start", "help"]))
async def help_(_, m):
    await m.reply("Send a file, a direct link or a t.me link.\n/yt URL\n/remotes\n"
                  "/ls remote:folder\n/search remote: word\n/get remote:file\n"
                  "/copy source:path dest:path\n/move remote:file remote:folder\n/rename remote:file newname\n/delete remote:file\n/tasks\n/cancel ID")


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


@app.on_message(mine & (filters.media | filters.text))
async def incoming(_, m):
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
    source = pending.pop(q.message.id, None)
    if not source:
        return await q.answer("Expired. Send it again")
    await q.message.edit(f"Destination: {q.data}")
    await add(q.message, f"{source[0]} -> {q.data}", lambda: transfer(source, q.data))


async def main():
    await app.start()
    await app.set_bot_commands([BotCommand(c, d) for c, d in [
        ("search", "Find a file: gdrive: word"), ("ls", "List a folder"),
        ("get", "Fetch a cloud file"), ("copy", "Copy a file"), ("move", "Move a file"),
        ("rename", "Rename a file"), ("delete", "Delete a file"), ("yt", "Download a video"),
        ("remotes", "Connected clouds"), ("tasks", "Task status"), ("cancel", "Stop a task"),
        ("help", "All commands")]])
    job = asyncio.create_task(worker())
    print("Bot started")
    await idle()
    job.cancel()
    await app.stop()

loop.run_until_complete(main())
