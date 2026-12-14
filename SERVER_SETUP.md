# Running Clouds Courier on a server

A small always-on Linux server (Ubuntu 22.04 or 24.04, 2 GB RAM or more) keeps the bot online all the time.
Scheduled rules, the file index and long downloads then keep working, and nothing resets like on Colab.

## 1. Install the tools

```bash
sudo apt update
sudo apt install -y python3-venv python3-pip git ffmpeg aria2 p7zip-full p7zip-rar rclone openssl
```

## 2. Get the code

```bash
git clone https://github.com/Nimbus-Forge/CloudsCourier
cd CloudsCourier
python3 -m venv venv
venv/bin/pip install -r requirements.txt "yt-dlp[default]"
```

## 3. Create the `.env` file

Create a file named `.env` in the same folder. Never upload it to GitHub.

```
API_ID=123456
API_HASH=your_api_hash
BOT_TOKEN=your_bot_token
USER_ID=your_telegram_user_id
DUMP_ID=-100your_dump_channel
CONF_PASS=your_backup_passphrase
GD_CLIENT_ID=your_google_client_id
GD_CLIENT_SECRET=your_google_client_secret
RCLONE_CONF_B64=the_same_base64_text_you_used_in_colab
```

Optional settings:

```
MAX_TASKS=2
RETRIES=1
BWLIMIT=10M
```

Torrents stay off unless you add `ENABLE_TORRENT=1`. Turn them on only for content you may legally download.
Torrent search also needs `TORZNAB_URL` and `TORZNAB_KEY` from your own Jackett or Prowlarr.

## 4. Test it

```bash
./run_server.sh
```

When it prints `Bot started`, send `/menu` to your bot. Press Ctrl+C to stop.

## 5. Keep it running

Create `/etc/systemd/system/cloudscourier.service` (replace `USER` with your Linux username):

```
[Unit]
Description=Clouds Courier bot
After=network-online.target

[Service]
User=USER
WorkingDirectory=/home/USER/CloudsCourier
ExecStart=/home/USER/CloudsCourier/run_server.sh
Restart=always
RestartSec=10

[Install]
WantedBy=multi-user.target
```

Then:

```bash
sudo systemctl daemon-reload
sudo systemctl enable --now cloudscourier
journalctl -u cloudscourier -f      # live log
```

## 6. Update later

```bash
cd ~/CloudsCourier && git pull && sudo systemctl restart cloudscourier
```

## Good to know

- Stop the Colab cell before starting the server. Two copies cannot use the same bot token.
- Your accounts and settings are restored from the encrypted backup in your Drive on first start.
- YouTube can still block some server addresses. A home connection is blocked least.
