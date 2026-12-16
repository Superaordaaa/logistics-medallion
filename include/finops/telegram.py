"""Bot Telegram pribadi untuk laporan biaya BigQuery. Hanya melayani satu user: TELEGRAM_USER_ID.

  python -m finops.telegram whoami   # tampilkan ID pengirim pesan terakhir (untuk setup)
  python -m finops.telegram test     # kirim pesan tes ke TELEGRAM_USER_ID
  python -m finops.telegram          # dengarkan perintah (long polling, tanpa port terbuka)
"""
from __future__ import annotations

import os
import sys
import time

HELP = "Perintah:\n/biaya - pemakaian BigQuery bulan ini (data counter terakhir)"


class TelegramError(RuntimeError):
    pass


def call(method: str, http_timeout: int = 30, **params):
    """Token ada di dalam URL, jadi exception asli dari requests nggak boleh bocor ke log."""
    import requests

    url = f"https://api.telegram.org/bot{os.environ['TELEGRAM_BOT_TOKEN']}/{method}"
    try:
        r = requests.post(url, json=params, timeout=http_timeout)
        body = r.json()
    except (requests.RequestException, ValueError) as e:
        raise TelegramError(f"{method} gagal: {type(e).__name__}") from None
    if not body.get("ok"):
        raise TelegramError(f"{method} ditolak: HTTP {r.status_code} {body.get('description', '')}")
    return body["result"]


def owner_id() -> int:
    return int(os.environ["TELEGRAM_USER_ID"])


def send(text: str) -> None:
    # Di chat pribadi, chat_id = user_id
    call("sendMessage", chat_id=owner_id(), text=text)


def is_owner(message: dict) -> bool:
    """Harus dari akun pemilik DAN di chat pribadi, supaya balasan nggak terbaca anggota grup."""
    return (
        message.get("from", {}).get("id") == owner_id()
        and message.get("chat", {}).get("type") == "private"
    )


def cost_text() -> str:
    from finops.usage import current_report

    if os.getenv("GCP_PROJECT_ID", "your-sandbox-project-id") in ("", "your-sandbox-project-id"):
        return "BigQuery belum disetup (GCP_PROJECT_ID masih kosong)."
    return current_report()


def handle(message: dict) -> None:
    if not is_owner(message):
        print("Pesan dari user lain diabaikan", flush=True)
        return
    words = (message.get("text") or "").split()
    command = words[0].split("@")[0].lower() if words else ""
    if command != "/biaya":
        send(HELP)
        return
    try:
        text = cost_text()
    except Exception as e:  # bot harus tetap hidup; detailnya cukup di log
        print(f"/biaya gagal: {type(e).__name__}: {e}", flush=True)
        text = f"Gagal ambil data: {type(e).__name__}. Cek log bot."
    send(text)


def listen() -> None:
    owner_id()  # gagal di awal kalau ID belum diisi
    offset = 0
    print("Bot jalan", flush=True)
    while True:
        try:
            for u in call("getUpdates", http_timeout=70, timeout=50, offset=offset, allowed_updates=["message"]):
                offset = u["update_id"] + 1
                if "message" in u:
                    handle(u["message"])
        except TelegramError as e:
            print(e, flush=True)
            time.sleep(10)


def whoami() -> None:
    senders = {
        u["message"]["from"]["id"]: u["message"]["from"].get("first_name", "")
        for u in call("getUpdates")
        if "from" in u.get("message", {})
    }
    for user_id, name in senders.items():
        print(f"{user_id}  {name}")
    if not senders:
        print("Belum ada pesan. Kirim /start ke bot dulu, lalu ulangi.")


if __name__ == "__main__":
    command = sys.argv[1] if len(sys.argv) > 1 else "listen"
    {"listen": listen, "whoami": whoami, "test": lambda: send("Tes: bot biaya BigQuery tersambung.")}[command]()
