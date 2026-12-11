# File Bot (core version)

Owner-only Telegram bot for moving files between links, Telegram and clouds.

## Run in Colab
1. Upload `bot.py`, `requirements.txt` and your `rclone.conf` to `/content`.
2. Add API_ID, API_HASH, BOT_TOKEN, USER_ID, DUMP_ID in Colab Secrets (key icon) and allow notebook access.
3. Run:

```python
!apt-get install -y -q aria2 ffmpeg
!curl -s https://rclone.org/install.sh | bash
!pip install -q -r requirements.txt
import os
from google.colab import userdata
for k in ["API_ID", "API_HASH", "BOT_TOKEN", "USER_ID", "DUMP_ID"]:
    os.environ[k] = userdata.get(k)
os.environ["RCLONE_CONFIG"] = "/content/rclone.conf"
!python bot.py
```

## Cloud accounts
Run `rclone config` on your computer, add Google Drive, MEGA, etc., then upload the resulting `rclone.conf`. `rclone config file` shows where it is. Never put it on GitHub. Without it, only Telegram is offered.
