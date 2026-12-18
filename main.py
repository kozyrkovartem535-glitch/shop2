# -*- coding: utf-8 -*-
"""
Магазин — Telegram digital goods store (xRocket + Crypto Pay polling)
Python + requests + SQLite. No aiogram/telebot/PTB.

Install:
    py -m pip install requests

Run:
    py store_no_webhook.py

IMPORTANT:
1) Replace BOT_TOKEN with a NEW token from @BotFather.
2) Replace XROCKET_API_TOKEN with a NEW xRocket Pay API token.
3) Crypto Pay is checked automatically through getInvoices; no Crypto Pay webhook is needed.
4) xRocket callback listener remains separate.
5) The old credentials pasted into chat must be revoked/rotated.
"""

import hashlib
import hmac
import json
import logging
import os
import sqlite3
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime
from decimal import Decimal, InvalidOperation
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

import requests

# --------------------------- SETTINGS ---------------------------------------
BOT_TOKEN = os.getenv("BOT_TOKEN", "PASTE_NEW_TELEGRAM_BOT_TOKEN")
OWNER_ID = 796141839

XROCKET_API_TOKEN = os.getenv("XROCKET_API_TOKEN", "PASTE_NEW_XROCKET_API_TOKEN")
XROCKET_WEBHOOK_SECRET = os.getenv("XROCKET_WEBHOOK_SECRET", "PASTE_NEW_XROCKET_WEBHOOK_SECRET")
XROCKET_TESTNET = False  # PRODUCTION: реальные платежи
XROCKET_CURRENCY = "USDT"
REFERRAL_REWARD_USDT = Decimal("0.50")
MIN_DEPOSIT_USDT = Decimal("1.00")
MAX_DEPOSIT_USDT = Decimal("10000.00")
BOT_USERNAME = ""
XROCKET_WEBHOOK_HOST = "0.0.0.0"
XROCKET_WEBHOOK_PORT = int(os.getenv("PORT", "8088"))
XROCKET_WEBHOOK_PATH = "/xrocket-webhook"
XROCKET_PUBLIC_WEBHOOK_URL = os.getenv("XROCKET_PUBLIC_WEBHOOK_URL", "")

# Crypto Pay (@CryptoBot) — create an app in Crypto Pay and paste its API token.
CRYPTO_PAY_API_TOKEN = os.getenv("CRYPTO_PAY_API_TOKEN", "")
CRYPTO_PAY_API_URL = "https://pay.crypt.bot/api"
CRYPTO_PAY_ASSET = "USDT"

POLL_TIMEOUT = 25
DB_PATH = os.getenv("DB_PATH", "store.sqlite3")
BOT_NAME = "Магазин"
CURRENCY = "USDT"

CATEGORIES = [
    "📩 Почты", "👛 Кошельки | Банки", "🛡 VPN", "🌐 Прокси",
    "👥 Соц Сети", "✅ Верификации", "🛍 Объявления", "📲 E-sim",
]
WALLET_SUBCATEGORIES = ["🏦 Банки | RU", "👛 Кошельки"]
PRODUCT_CATEGORIES = [
    category for category in CATEGORIES if category != "👛 Кошельки | Банки"
] + WALLET_SUBCATEGORIES + ["👛 Кошельки | Банки"]
# ---------------------------------------------------------------------------

TG_API = f"https://api.telegram.org/bot{BOT_TOKEN}/" if BOT_TOKEN else ""
XR_API = ("https://pay.api.testnet.xrocket.exchange" if XROCKET_TESTNET
          else "https://pay.api.xrocket.exchange")

logging.basicConfig(level=logging.INFO,
                    format="%(asctime)s | %(levelname)s | %(message)s")
log = logging.getLogger("store")

db_lock = threading.RLock()
state_lock = threading.RLock()
user_states = {}
http = requests.Session()
broadcast_pool = ThreadPoolExecutor(max_workers=8)


def now():
    return datetime.now().strftime("%Y-%m-%d %H:%M:%S")


def db():
    con = sqlite3.connect(DB_PATH, timeout=30)
    con.row_factory = sqlite3.Row
    con.execute("PRAGMA foreign_keys=ON")
    con.execute("PRAGMA journal_mode=WAL")
    con.execute("PRAGMA busy_timeout=30000")
    return con


def init_db():
    with db_lock, db() as con:
        con.executescript("""
        CREATE TABLE IF NOT EXISTS shop_users(
            user_id INTEGER PRIMARY KEY, username TEXT, first_name TEXT,
            created_at TEXT NOT NULL, last_seen TEXT NOT NULL
        );
        CREATE TABLE IF NOT EXISTS admins(
            user_id INTEGER PRIMARY KEY, added_by INTEGER NOT NULL, added_at TEXT NOT NULL
        );
        CREATE TABLE IF NOT EXISTS products(
            id INTEGER PRIMARY KEY AUTOINCREMENT, title TEXT NOT NULL,
            description TEXT NOT NULL DEFAULT '', price REAL NOT NULL,
            category TEXT NOT NULL DEFAULT 'Без категории', photo_file_id TEXT,
            delivery_mode TEXT NOT NULL DEFAULT 'both', active INTEGER NOT NULL DEFAULT 1,
            created_at TEXT NOT NULL
        );
        CREATE TABLE IF NOT EXISTS stock(
            id INTEGER PRIMARY KEY AUTOINCREMENT, product_id INTEGER NOT NULL,
            payload TEXT NOT NULL, status TEXT NOT NULL DEFAULT 'available',
            order_id INTEGER, created_at TEXT NOT NULL,
            FOREIGN KEY(product_id) REFERENCES products(id)
        );
        CREATE TABLE IF NOT EXISTS orders(
            id INTEGER PRIMARY KEY AUTOINCREMENT, user_id INTEGER NOT NULL,
            username TEXT, product_id INTEGER NOT NULL, quantity INTEGER NOT NULL DEFAULT 1,
            total REAL NOT NULL, status TEXT NOT NULL DEFAULT 'pending_payment',
            delivery_text TEXT, invoice_id TEXT, payment_url TEXT, paid_at TEXT,
            payment_provider TEXT NOT NULL DEFAULT 'xrocket',
            created_at TEXT NOT NULL, updated_at TEXT NOT NULL,
            FOREIGN KEY(product_id) REFERENCES products(id)
        );
        CREATE TABLE IF NOT EXISTS webhook_events(
            event_id TEXT PRIMARY KEY, received_at TEXT NOT NULL
        );
        CREATE TABLE IF NOT EXISTS wallets(
            user_id INTEGER PRIMARY KEY, balance_usdt TEXT NOT NULL DEFAULT '0.00',
            FOREIGN KEY(user_id) REFERENCES shop_users(user_id)
        );
        CREATE TABLE IF NOT EXISTS referrals(
            referred_user_id INTEGER PRIMARY KEY, referrer_user_id INTEGER NOT NULL,
            created_at TEXT NOT NULL, rewarded_at TEXT,
            reward_usdt TEXT NOT NULL DEFAULT '0.50',
            FOREIGN KEY(referred_user_id) REFERENCES shop_users(user_id),
            FOREIGN KEY(referrer_user_id) REFERENCES shop_users(user_id)
        );
        CREATE TABLE IF NOT EXISTS deposits(
            id INTEGER PRIMARY KEY AUTOINCREMENT, user_id INTEGER NOT NULL,
            amount_usdt TEXT NOT NULL, invoice_id TEXT, payment_url TEXT,
            payment_provider TEXT NOT NULL DEFAULT 'xrocket',
            status TEXT NOT NULL DEFAULT 'pending', created_at TEXT NOT NULL,
            paid_at TEXT, event_id TEXT UNIQUE,
            FOREIGN KEY(user_id) REFERENCES shop_users(user_id)
        );
        CREATE INDEX IF NOT EXISTS idx_deposits_user ON deposits(user_id,id);
        CREATE INDEX IF NOT EXISTS idx_products_active ON products(active);
        CREATE INDEX IF NOT EXISTS idx_stock_available ON stock(product_id,status,id);
        CREATE INDEX IF NOT EXISTS idx_orders_user ON orders(user_id,id);
        """)
        cols = {r["name"] for r in con.execute("PRAGMA table_info(orders)")}
        for name, typ in (("invoice_id", "TEXT"), ("payment_url", "TEXT"),
                          ("paid_at", "TEXT"), ("payment_provider", "TEXT NOT NULL DEFAULT 'xrocket'")):
            if name not in cols:
                con.execute(f"ALTER TABLE orders ADD COLUMN {name} {typ}")
        deposit_cols = {r["name"] for r in con.execute("PRAGMA table_info(deposits)")}
        if "payment_provider" not in deposit_cols:
            con.execute("ALTER TABLE deposits ADD COLUMN payment_provider TEXT NOT NULL DEFAULT 'xrocket'")
        con.execute("INSERT OR IGNORE INTO admins(user_id,added_by,added_at) VALUES(?,?,?)",
                    (OWNER_ID, OWNER_ID, now()))


def tg(method, data=None, files=None, timeout=18):
    try:
        response = http.post(TG_API + method, data=data or {}, files=files, timeout=timeout)
        try:
            result = response.json()
        except ValueError:
            log.error("Telegram non-JSON response for %s: %s", method, response.text[:300])
            return {"ok": False}
        if not result.get("ok"):
            log.warning("Telegram %s: %s", method, result)
        return result
    except requests.RequestException:
        log.exception("Telegram API error: %s", method)
        return {"ok": False}


def send(chat_id, text, markup=None):
    payload = {"chat_id": chat_id, "text": text, "parse_mode": "HTML",
               "disable_web_page_preview": True}
    if markup:
        payload["reply_markup"] = json.dumps(markup, ensure_ascii=False)
    return tg("sendMessage", payload)


def send_photo(chat_id, photo, caption, markup=None):
    payload = {"chat_id": chat_id, "photo": photo, "caption": caption, "parse_mode": "HTML"}
    if markup:
        payload["reply_markup"] = json.dumps(markup, ensure_ascii=False)
    return tg("sendPhoto", payload)


def delete_message(chat_id, message_id):
    return tg("deleteMessage", {"chat_id": chat_id, "message_id": message_id})


def update_screen(chat_id, message_id, text, markup=None, old_is_photo=False):
    """Обновляет текущее экранное сообщение каталога вместо отправки нового."""
    if message_id and old_is_photo:
        delete_message(chat_id, message_id)
        return send(chat_id, text, markup)
    if message_id:
        payload = {"chat_id": chat_id, "message_id": message_id,
                   "text": text, "parse_mode": "HTML",
                   "disable_web_page_preview": True}
        if markup:
            payload["reply_markup"] = json.dumps(markup, ensure_ascii=False)
        result = tg("editMessageText", payload)
        if result.get("ok"):
            return result
    return send(chat_id, text, markup)


def answer_cb(callback_id, text=""):
    tg("answerCallbackQuery", {"callback_query_id": callback_id, "text": text}, timeout=8)


def esc(value):
    return (str(value or "").replace("&", "&amp;").replace("<", "&lt;")
            .replace(">", "&gt;").replace('"', "&quot;"))


def status_label(status, paid_at=None):
    if status == "pending_payment":
        return "⏳ Ожидает оплату"
    if status == "paid_waiting_delivery":
        return "💳 Оплачено · ожидает выдачу"
    if status == "delivered":
        return "✅ Оплачено · выдано" if paid_at else "⚠️ Выдача без подтверждения оплаты"
    if status == "rejected":
        return "❌ Отменено"
    return esc(status)


def set_state(uid, value):
    with state_lock:
        user_states[uid] = value


def get_state(uid):
    with state_lock:
        return user_states.get(uid)


def pop_state(uid):
    with state_lock:
        return user_states.pop(uid, None)


def is_admin(uid):
    if uid == OWNER_ID:
        return True
    with db_lock, db() as con:
        return con.execute("SELECT 1 FROM admins WHERE user_id=?", (uid,)).fetchone() is not None


def main_keyboard():
    return {
        "keyboard": [
            [{"text": "🛒 Каталог товаров"}],
            [{"text": "👤 Профиль"}, {"text": "ℹ️ Информация"}],
            [{"text": "🫀 Наши проекты"}],
        ],
        "resize_keyboard": True,
        "is_persistent": True,
        "input_field_placeholder": "Сообщение",
    }

def categories_keyboard():
    rows = [[{"text": name, "callback_data": f"shopcat:{i}"}]
            for i, name in enumerate(CATEGORIES)]
    return {"inline_keyboard": rows}

def show_categories(chat_id, message_id=None, old_is_photo=False):
    update_screen(chat_id, message_id, "📕 <b>Категории в магазине:</b>",
                  categories_keyboard(), old_is_photo)


def show_wallet_bank_menu(chat_id, message_id=None, old_is_photo=False):
    text = ("🏦 <b>Категория: 👛 Кошельки | Банки 👛</b>\n"
            "📝 <b>Описание:</b> По вопросам кошельков пишите сюда — "
            "<a href=\"https://t.me/GrdVerifyBot\">@GrdVerifyBot</a>")
    markup = {"inline_keyboard": [
        [{"text": "Банки | RU", "callback_data": "walletcat:bankru"}],
        [{"text": "Кошельки", "callback_data": "walletcat:wallets"}],
        [{"text": "Назад ко всем категориям", "callback_data": "shop:categories"}],
    ]}
    update_screen(chat_id, message_id, text, markup, old_is_photo)


def show_category_products(chat_id, category, back_callback="shop:categories",
                           message_id=None, old_is_photo=False):
    """Показывает товары одной категории компактным списком кнопок."""
    plain_category = category.split(" ", 1)[1] if " " in category else category
    with db_lock, db() as con:
        products = con.execute(
            "SELECT * FROM products WHERE active=1 AND category IN (?, ?) ORDER BY id DESC",
            (category, plain_category)
        ).fetchall()

    back_text = ("↩️ Назад к кошелькам и банкам"
                 if back_callback == "wallet:menu" else "Назад ко всем категориям")
    header = (f"📕 <b>Категория: {esc(category)}</b>\n"
              "📝 <b>Описание:</b> Выбери интересующий товар ниже.")

    rows = []
    for p in products:
        if p["delivery_mode"] in ("auto", "both"):
            qty_text = f"{stock_count(p['id'])} шт."
        else:
            qty_text = "В наличии"
        label = f"{p['title']} | {p['price']:.2f} USDT | {qty_text}"
        label = label if len(label) <= 58 else label[:55] + "..."
        rows.append([{"text": label, "callback_data": f"product:{p['id']}"}])

    rows.append([{"text": back_text, "callback_data": back_callback}])
    if not products:
        header += "\n\n<i>В этой категории пока нет товаров.</i>"
    update_screen(chat_id, message_id, header, {"inline_keyboard": rows}, old_is_photo)


def show_product_details(chat_id, pid, message_id=None, old_is_photo=False):
    """Карточка выбранного товара; покупка выполняется отдельной кнопкой."""
    product = get_product(pid)
    if not product:
        send(chat_id, "Товар больше недоступен.")
        return

    if product["delivery_mode"] in ("auto", "both"):
        stock_line = f"📦 Осталось: <b>{stock_count(pid)} шт.</b>"
    else:
        stock_line = "📦 Выдача: <b>вручную</b>"

    body = (f"🛍 <b>{esc(product['title'])}</b>\n\n"
            f"{esc(product['description'])}\n\n"
            f"💰 Цена: <b>{product['price']:.2f} USDT</b>\n"
            f"{stock_line}")
    markup = {"inline_keyboard": [
        [{"text": "🛒 Купить", "callback_data": f"buy:{pid}"}],
        [{"text": "↩️ Назад к товарам", "callback_data": f"backproduct:{pid}"}],
    ]}
    if product["photo_file_id"]:
        if message_id:
            delete_message(chat_id, message_id)
        send_photo(chat_id, product["photo_file_id"], body, markup)
    else:
        update_screen(chat_id, message_id, body, markup, old_is_photo)


def show_profile(uid, chat_id):
    with db_lock, db() as con:
        stats = con.execute(
            "SELECT COUNT(*) AS count FROM orders WHERE user_id=? AND paid_at IS NOT NULL",
            (uid,)
        ).fetchone()
        wallet = con.execute("SELECT balance_usdt FROM wallets WHERE user_id=?", (uid,)).fetchone()
    balance = Decimal(wallet["balance_usdt"]) if wallet else Decimal("0.00")
    keyboard = {"inline_keyboard": [
        [{"text": "💸 Пополнить баланс", "callback_data": "profile:topup"}],
        [{"text": "🤝 Реферальная система", "callback_data": "profile:referral"}],
        [{"text": "🧾 История покупок", "callback_data": "shop:orders"}],
        [{"text": "📜 Активировать купон", "callback_data": "profile:coupon"}],
    ]}
    send(chat_id,
         f"💰 <b>Ваш баланс:</b> {balance:.2f} USDT\n"
         f"👨‍💻 <b>ID:</b> <code>{uid}</code>\n"
         f"🛍 <b>Количество покупок:</b> <b>{stats['count']}</b>", keyboard)


def create_deposit_invoice(user_id, amount):
    # Счёт можно создать и без webhook; callback добавляется только при наличии URL.
    amount = Decimal(amount).quantize(Decimal("0.01"))
    with db_lock, db() as con:
        cur = con.execute(
            "INSERT INTO deposits(user_id,amount_usdt,created_at) VALUES(?,?,?)",
            (user_id, format(amount, ".2f"), now())
        )
        deposit_id = cur.lastrowid

    payload = {
        "priceAmount": format(amount, ".2f"),
        "priceCurrency": "USDT",
        "description": f"Пополнение баланса пользователя {user_id}",
        "clientInvoiceId": f"shop_deposit_{deposit_id}"
    }
    if XROCKET_PUBLIC_WEBHOOK_URL:
        payload["callback"] = {
            "callbackUrl": XROCKET_PUBLIC_WEBHOOK_URL,
            "payload": {"depositId": str(deposit_id)}
        }
    data, error = xrocket_request("POST", "/api/v1/invoices", payload)
    if error:
        with db_lock, db() as con:
            con.execute("UPDATE deposits SET status='failed' WHERE id=?", (deposit_id,))
        return None, error

    invoice = data.get("data", data) if isinstance(data, dict) else {}
    invoice_id = invoice.get("id")
    links = invoice.get("links") or {}
    pay_url = links.get("telegramBotLink") or invoice.get("url")
    if not invoice_id or not pay_url:
        log.error("Unexpected xRocket deposit invoice response: %s", data)
        with db_lock, db() as con:
            con.execute("UPDATE deposits SET status='failed' WHERE id=?", (deposit_id,))
        return None, "xRocket не вернул идентификатор счёта или ссылку оплаты."

    with db_lock, db() as con:
        con.execute("UPDATE deposits SET invoice_id=?,payment_url=?,payment_provider='xrocket' WHERE id=?",
                    (str(invoice_id), pay_url, deposit_id))
    return pay_url, None


def crypto_pay_request(method, payload=None):
    if not CRYPTO_PAY_API_TOKEN:
        return None, "Не настроен CRYPTO_PAY_API_TOKEN. Создай приложение в @CryptoBot → Crypto Pay → My Apps и вставь API-токен."
    try:
        response = http.post(
            f"{CRYPTO_PAY_API_URL}/{method}",
            headers={"Crypto-Pay-API-Token": CRYPTO_PAY_API_TOKEN,
                     "Content-Type": "application/json"},
            json=payload or {}, timeout=20)
        try:
            data = response.json()
        except ValueError:
            data = {"error": response.text[:300]}
        if response.status_code != 200 or not data.get("ok"):
            log.error("Crypto Pay %s failed: HTTP %s %s", method, response.status_code, data)
            return None, f"Crypto Pay API: {esc(data.get('error', data.get('description', 'неизвестная ошибка')))}"
        return data.get("result"), None
    except requests.RequestException as exc:
        log.exception("Crypto Pay request failed")
        return None, f"Ошибка соединения с Crypto Pay: {esc(exc)}"


def create_crypto_order_invoice(order_id):
    with db_lock, db() as con:
        row = con.execute("""SELECT o.*,p.title FROM orders o
            JOIN products p ON p.id=o.product_id WHERE o.id=?""", (order_id,)).fetchone()
    if not row:
        return None, "Покупка не найдена."
    result, error = crypto_pay_request("createInvoice", {
        "asset": CRYPTO_PAY_ASSET,
        "amount": format(Decimal(str(row["total"])).quantize(Decimal("0.01")), ".2f"),
        "description": f"Покупка #{order_id}: {row['title']}",
        "payload": f"shop_order_{order_id}",
        "allow_comments": False,
        "allow_anonymous": False
    })
    if error:
        return None, error
    invoice_id = result.get("invoice_id")
    pay_url = result.get("bot_invoice_url") or result.get("mini_app_invoice_url") or result.get("web_app_invoice_url")
    if not invoice_id or not pay_url:
        return None, "Crypto Pay не вернул ID счёта или ссылку оплаты."
    with db_lock, db() as con:
        con.execute("UPDATE orders SET invoice_id=?,payment_url=?,payment_provider='crypto',updated_at=? WHERE id=?",
                    (str(invoice_id), pay_url, now(), order_id))
    return pay_url, None


def create_crypto_deposit_invoice(user_id, amount):
    amount = Decimal(amount).quantize(Decimal("0.01"))
    with db_lock, db() as con:
        cur = con.execute("INSERT INTO deposits(user_id,amount_usdt,created_at,payment_provider) VALUES(?,?,?,'crypto')",
                          (user_id, format(amount, ".2f"), now()))
        deposit_id = cur.lastrowid
    result, error = crypto_pay_request("createInvoice", {
        "asset": CRYPTO_PAY_ASSET,
        "amount": format(amount, ".2f"),
        "description": f"Пополнение баланса пользователя {user_id}",
        "payload": f"shop_deposit_{deposit_id}",
        "allow_comments": False,
        "allow_anonymous": False
    })
    if error:
        with db_lock, db() as con:
            con.execute("UPDATE deposits SET status='failed' WHERE id=?", (deposit_id,))
        return None, error
    invoice_id = result.get("invoice_id")
    pay_url = result.get("bot_invoice_url") or result.get("mini_app_invoice_url") or result.get("web_app_invoice_url")
    if not invoice_id or not pay_url:
        with db_lock, db() as con:
            con.execute("UPDATE deposits SET status='failed' WHERE id=?", (deposit_id,))
        return None, "Crypto Pay не вернул ID счёта или ссылку оплаты."
    with db_lock, db() as con:
        con.execute("UPDATE deposits SET invoice_id=?,payment_url=? WHERE id=?",
                    (str(invoice_id), pay_url, deposit_id))
    return pay_url, None


def profile_action(uid, chat_id, action):
    if action == "topup":
        set_state(uid, {"step": "deposit_amount"})
        send(chat_id,
             f"💸 <b>Пополнение баланса USDT</b>\n\n"
             f"Введи сумму от {MIN_DEPOSIT_USDT:.2f} до {MAX_DEPOSIT_USDT:.2f} USDT.\n"
             "После ввода суммы можно выбрать xRocket или Crypto Bot. Баланс зачислится после подтверждения оплаты.")
        return

    if action == "referral":
        with db_lock, db() as con:
            invited = con.execute(
                "SELECT COUNT(*) AS n FROM referrals WHERE referrer_user_id=?", (uid,)
            ).fetchone()["n"]
            rewarded = con.execute(
                "SELECT COUNT(*) AS n FROM referrals WHERE referrer_user_id=? AND rewarded_at IS NOT NULL",
                (uid,)
            ).fetchone()["n"]
            earned = con.execute(
                "SELECT COALESCE(SUM(CAST(reward_usdt AS REAL)),0) AS total "
                "FROM referrals WHERE referrer_user_id=? AND rewarded_at IS NOT NULL", (uid,)
            ).fetchone()["total"]
        link = f"https://t.me/{BOT_USERNAME}?start=ref_{uid}" if BOT_USERNAME else "Ссылка появится после запуска бота."
        send(chat_id,
             "🤝 <b>Реферальная система</b>\n\n"
             f"👥 Приглашено: <b>{invited}</b>\n"
             f"✅ Выполнили первое пополнение: <b>{rewarded}</b>\n"
             f"💎 Получено наград: <b>{Decimal(str(earned)):.2f} USDT</b>\n\n"
             f"🎁 Награда за приглашённого: <b>{REFERRAL_REWARD_USDT:.2f} USDT</b>\n"
             "Она начисляется один раз после первого успешного пополнения приглашённого.\n\n"
             f"🔗 Твоя ссылка:\n<code>{esc(link)}</code>",
             {"inline_keyboard": [[{"text": "🔄 Обновить", "callback_data": "profile:referral"}]]})
        return

    if action == "coupon":
        send(chat_id, "📜 <b>Активация купона</b>\n\nСистема купонов пока не подключена.")
        return
    send(chat_id, "Раздел пока недоступен.")


def information_keyboard():
    return {"inline_keyboard": [
        [
            {"text": "🆘 Тех. поддержка", "callback_data": "info:support"},
            {"text": "📩 Реклама", "callback_data": "info:ads"},
        ],
        [{"text": "🧠 Правила", "callback_data": "info:rules"}],
        [
            {"text": "📄 Политика конфиденциальности", "callback_data": "info:privacy"},
            {"text": "📑 Пользовательское соглашение", "callback_data": "info:agreement"},
        ],
        [{"text": "🫀 Наши проекты", "callback_data": "info:projects"}],
    ]}


def show_information(chat_id):
    send(chat_id, "❗ <b>Выберите действие:</b>", information_keyboard())


def information_action(chat_id, action):
    if action == "projects":
        show_projects(chat_id)
        return

    agreement = (
        "📑 <b>ПОЛЬЗОВАТЕЛЬСКОЕ СОГЛАШЕНИЕ</b>\n"
        "<i>Условия использования цифрового магазина</i>\n\n"
        "<b>1. Общие положения</b>\n"
        "Используя бота, просматривая каталог или оформляя заказ, вы подтверждаете, "
        "что ознакомились с настоящими условиями и принимаете их. Если вы не согласны "
        "с условиями, пожалуйста, не используйте магазин.\n\n"
        "<b>2. Товары и информация</b>\n"
        "Магазин предлагает цифровые товары и услуги. Описание, состав, цена и способ "
        "выдачи указываются в карточке товара. Перед оплатой внимательно проверяйте "
        "характеристики выбранного товара. Наличие может меняться.\n\n"
        "<b>3. Заказ и оплата</b>\n"
        "Цены указываются в USDT. Заказ считается оплаченным только после подтверждения "
        "платежа платёжной системой. Создание счёта или переход по ссылке на оплату "
        "само по себе не означает, что деньги получены. Не отправляйте оплату на "
        "адреса или реквизиты, которые не были сформированы ботом.\n\n"
        "<b>4. Выдача товара</b>\n"
        "Цифровой товар выдаётся автоматически либо вручную — в зависимости от карточки. "
        "При ручной выдаче срок может зависеть от доступности администратора. После "
        "оплаты проверьте сообщения от бота и сохраните полученные данные.\n\n"
        "<b>5. Возвраты и спорные ситуации</b>\n"
        "Если оплата прошла, но товар не поступил, либо товар не соответствует описанию, "
        "обратитесь в техническую поддержку и приложите номер заказа и подтверждение "
        "платежа. Каждое обращение рассматривается индивидуально. Возврат не может "
        "быть обещан автоматически; решение принимается с учётом фактических обстоятельств "
        "и применимого законодательства.\n\n"
        "<b>6. Обязанности пользователя</b>\n"
        "Пользователь обязуется указывать корректные данные, самостоятельно обеспечивать "
        "безопасность своего Telegram-аккаунта и не использовать магазин для мошенничества, "
        "нарушения закона, обмана третьих лиц или нарушения чужих прав. Не передавайте "
        "полученные цифровые данные посторонним, если это может привести к потере доступа.\n\n"
        "<b>7. Ограничения и доступность</b>\n"
        "Администрация вправе временно ограничить доступ к функциям при технических "
        "неполадках, подозрении на злоупотребление или необходимости обслуживания. "
        "Информация о товарах и условия работы могут обновляться; к уже оплаченному "
        "заказу применяются условия, действовавшие при его оформлении, насколько это "
        "не противоречит закону.\n\n"
        "<b>8. Ответственность</b>\n"
        "Пользователь самостоятельно оценивает совместимость и назначение приобретаемого "
        "цифрового товара. Ничто в соглашении не ограничивает права потребителя и иные "
        "права, которые не могут быть ограничены применимым законодательством.\n\n"
        "<b>9. Поддержка и связь</b>\n"
        "По вопросам заказа, оплаты или работы магазина обращайтесь через раздел "
        "«Тех. поддержка» в меню информации. Для ускорения проверки укажите Telegram ID, "
        "дату платежа и сведения о заказе.\n\n"
        "<b>10. Принятие и обновление условий</b>\n"
        "Продолжая пользоваться магазином после публикации обновлённой версии, вы "
        "принимаете обновлённые условия. Актуальная версия доступна в разделе "
        "«Пользовательское соглашение».\n\n"
        "<i>Это базовый шаблон условий магазина, а не юридическое заключение. "
        "Перед коммерческим запуском проверьте его на соответствие законам стран, "
        "в которых работаете и продаёте товары.</i>"
    )

    messages = {
        "support": "🆘 <b>Техническая поддержка</b>\n\n"
                   "Контакт поддержки ещё не настроен.",
        "ads": "📩 <b>Реклама</b>\n\n"
               "По вопросам размещения рекламы свяжитесь с администрацией через поддержку.",
        "rules": "🧠 <b>Правила магазина</b>\n\n"
                 "• Перед оплатой внимательно читайте описание товара.\n"
                 "• Оплачивайте только счёт, созданный ботом.\n"
                 "• Не отправляйте продавцу пароли от личных аккаунтов и банковские "
                 "коды подтверждения.\n"
                 "• Не используйте товары для мошенничества или нарушения закона.\n"
                 "• При проблеме с заказом обратитесь в поддержку и приложите подтверждение оплаты.",
        "privacy": "📄 <b>Политика конфиденциальности</b>\n\n"
                   "Бот обрабатывает Telegram ID, имя пользователя (если указано), "
                   "сведения о заказах и платежах, а также технические данные, необходимые "
                   "для работы магазина. Эти данные используются для оформления и выдачи "
                   "заказов, поддержки, учёта платежей и предотвращения злоупотреблений. "
                   "Не отправляйте боту лишние персональные данные. Запросы по вопросам "
                   "данных можно направить через техническую поддержку.",
        "agreement": agreement,
    }
    send(chat_id, messages.get(action, "Раздел пока недоступен."))


def show_projects(chat_id):
    text = (
        "🫀 <b>Наши проекты</b>\n\n"
        "Следить за обновлениями, новыми проектами и объявлениями можно "
        "в нашем Telegram-канале:"
    )
    markup = {"inline_keyboard": [
        [{"text": "🚀 Все проекты — ProjectsGRD", "url": "https://t.me/ProjectsGRD"}],
    ]}
    send(chat_id, text, markup)


def admin_keyboard():
    rows = [
        [{"text": "➕ Добавить товар", "callback_data": "adm:add"}],
        [{"text": "📦 Товары", "callback_data": "adm:products"},
         {"text": "🗑 Удалить товар", "callback_data": "adm:delete_products"}],
        [{"text": "🧾 Заказы", "callback_data": "adm:orders"}],
        [{"text": "📣 Рассылка", "callback_data": "adm:broadcast"},
         {"text": "📊 Статистика", "callback_data": "adm:stats"}],
    ]
    if OWNER_ID:
        rows.append([{"text": "👥 Администраторы", "callback_data": "adm:admins"}])
    return {"inline_keyboard": rows}


def get_product(pid, active_only=True):
    query = "SELECT * FROM products WHERE id=?"
    if active_only:
        query += " AND active=1"
    with db_lock, db() as con:
        return con.execute(query, (pid,)).fetchone()


def stock_count(pid):
    with db_lock, db() as con:
        return con.execute("""SELECT COUNT(*) n FROM stock
            WHERE product_id=? AND status='available'""", (pid,)).fetchone()["n"]


def catalog(chat_id):
    show_categories(chat_id)


def create_order(user, pid):
    product = get_product(pid)
    if not product:
        return None, "Товар больше недоступен."
    if product["delivery_mode"] == "auto" and stock_count(pid) < 1:
        return None, "Этот товар временно закончился."
    stamp = now()
    with db_lock, db() as con:
        cur = con.execute("""INSERT INTO orders(user_id,username,product_id,quantity,total,
            status,created_at,updated_at) VALUES(?,?,?,1,?,'pending_payment',?,?)""",
            (user["id"], user.get("username"), pid, product["price"], stamp, stamp))
        return cur.lastrowid, None


def notify_admins(text, markup=None):
    with db_lock, db() as con:
        ids = [r["user_id"] for r in con.execute("SELECT user_id FROM admins")]
    for uid in set(ids + [OWNER_ID]):
        send(uid, text, markup)


def show_order_admin(order_id):
    with db_lock, db() as con:
        o = con.execute("""SELECT o.*,p.title FROM orders o
            JOIN products p ON p.id=o.product_id WHERE o.id=?""", (order_id,)).fetchone()
    if not o:
        return
    body = (f"🧾 <b>Покупка</b>\nТовар: {esc(o['title'])}\n"
            f"Покупатель: <code>{o['user_id']}</code>\n"
            f"Username: @{esc(o['username'] or 'не указан')}\n"
            f"Сумма: <b>{o['total']:.2f} {CURRENCY}</b>\n"
            f"Статус: {status_label(o['status'], o['paid_at'])}")
    buttons = []
    if o["status"] == "paid_waiting_delivery" and o["paid_at"]:
        buttons.append([{"text": "✉️ Выдать вручную", "callback_data": f"deliver:{order_id}"}])
    elif o["status"] == "pending_payment":
        buttons.append([{"text": "❌ Отменить неоплаченный счёт", "callback_data": f"reject:{order_id}"}])
    if buttons:
        notify_admins(body, {"inline_keyboard": buttons})
    else:
        notify_admins(body)


def xrocket_request(method, path, payload=None):
    if not XROCKET_API_TOKEN or XROCKET_API_TOKEN.startswith("PASTE_"):
        return None, "Не настроен XROCKET_API_TOKEN. Вставь новый API-токен xRocket."
    try:
        response = http.request(method, XR_API + path,
            headers={"Authorization": f"Bearer {XROCKET_API_TOKEN}",
                     "Content-Type": "application/json"},
            json=payload, timeout=18)
        try:
            data = response.json()
        except ValueError:
            data = {"message": response.text[:400]}
        if not 200 <= response.status_code < 300:
            log.error("xRocket HTTP %s: %s", response.status_code, data)
            if response.status_code == 401:
                return None, "xRocket HTTP 401: токен не принят. Проверь токен и среду (testnet/production)."
            return None, f"xRocket HTTP {response.status_code}: {esc(data)}"
        return data, None
    except requests.RequestException as exc:
        log.exception("xRocket request failed")
        return None, f"Ошибка соединения с xRocket: {esc(exc)}"


def create_xrocket_invoice(order_id):
    with db_lock, db() as con:
        row = con.execute("""SELECT o.*,p.title FROM orders o
            JOIN products p ON p.id=o.product_id WHERE o.id=?""", (order_id,)).fetchone()
    if not row:
        return None, "Покупка не найдена."
    payload = {
        "priceAmount": str(Decimal(str(row["total"])).quantize(Decimal("0.01"))),
        "priceCurrency": XROCKET_CURRENCY,
        "description": f"Покупка: {row['title']}",
        "clientInvoiceId": f"shop_order_{order_id}"
    }
    if XROCKET_PUBLIC_WEBHOOK_URL:
        payload["callback"] = {
            "callbackUrl": XROCKET_PUBLIC_WEBHOOK_URL,
            "payload": {"orderId": str(order_id)}
        }
    data, error = xrocket_request("POST", "/api/v1/invoices", payload)
    if error:
        return None, error
    invoice = data.get("data", data) if isinstance(data, dict) else {}
    invoice_id = invoice.get("id")
    links = invoice.get("links") or {}
    pay_url = links.get("telegramBotLink") or invoice.get("url")
    if not invoice_id or not pay_url:
        log.error("Unexpected xRocket invoice response: %s", data)
        return None, "Ответ xRocket не содержит ожидаемые id/ссылку. Нужна проверка формата ответа API."
    with db_lock, db() as con:
        con.execute("""UPDATE orders SET invoice_id=?,payment_url=?,payment_provider='xrocket',updated_at=?
            WHERE id=?""", (str(invoice_id), pay_url, now(), order_id))
    return pay_url, None


def deliver_order(order_id, delivery_text, admin_chat_id):
    with db_lock, db() as con:
        order = con.execute("SELECT * FROM orders WHERE id=?", (order_id,)).fetchone()
        if not order:
            send(admin_chat_id, "Покупка не найдена.")
            return
        if not order["paid_at"] or order["status"] != "paid_waiting_delivery":
            send(admin_chat_id, "⛔ Выдача запрещена: подтверждённая оплата не найдена или покупка уже обработана.")
            return
        cur = con.execute("""UPDATE orders SET status='delivered',delivery_text=?,updated_at=?
            WHERE id=? AND status='paid_waiting_delivery' AND paid_at IS NOT NULL""",
            (delivery_text, now(), order_id))
        if cur.rowcount != 1:
            send(admin_chat_id, "Покупка уже обработана.")
            return
    send(order["user_id"], f"🎉 <b>Покупка готова!</b>\n\n{esc(delivery_text)}", main_keyboard())
    send(admin_chat_id, "✅ Товар выдан покупателю.")


def fulfill_paid_order(order_id):
    """Called only after a verified payment (xRocket callback or Crypto Pay API poll). paid_at is the source of truth."""
    with db_lock, db() as con:
        order = con.execute("""SELECT o.*,p.title,p.delivery_mode FROM orders o
            JOIN products p ON p.id=o.product_id WHERE o.id=?""", (order_id,)).fetchone()
        if not order or order["status"] != "pending_payment" or order["paid_at"]:
            return False
        paid_stamp = now()
        # Atomic transition: duplicate/replayed webhooks cannot confirm or deliver twice.
        cur = con.execute("""UPDATE orders SET paid_at=?,status='paid_waiting_delivery',updated_at=?
            WHERE id=? AND status='pending_payment' AND paid_at IS NULL""",
            (paid_stamp, paid_stamp, order_id))
        if cur.rowcount != 1:
            return False
        payload = None
        auto = False
        if order["delivery_mode"] in ("auto", "both"):
            stock = con.execute("""SELECT * FROM stock WHERE product_id=?
                AND status='available' ORDER BY id LIMIT 1""",
                (order["product_id"],)).fetchone()
            if stock:
                con.execute("UPDATE stock SET status='sold',order_id=? WHERE id=? AND status='available'",
                            (order_id, stock["id"]))
                con.execute("""UPDATE orders SET status='delivered',delivery_text=?,updated_at=?
                    WHERE id=? AND status='paid_waiting_delivery' AND paid_at IS NOT NULL""",
                    (stock["payload"], now(), order_id))
                payload = stock["payload"]
                auto = True
        user_id = order["user_id"]
        title = order["title"]
    if auto:
        send(user_id, f"🎉 <b>Оплата подтверждена!</b>\nТовар: {esc(title)}\n\nТвои данные:\n<code>{esc(payload)}</code>",
             main_keyboard())
        notify_admins(f"✅ Оплата подтверждена, товар «{esc(title)}» выдан автоматически.")
    else:
        send(user_id, f"✅ <b>Оплата подтверждена!</b>\nТовар «{esc(title)}» передан на выдачу.", main_keyboard())
        notify_admins(f"💳 Оплата подтверждена: «{esc(title)}». Требуется ручная выдача.",
                      {"inline_keyboard": [[{"text": "✉️ Выдать товар", "callback_data": f"deliver:{order_id}"}]]})
    return True


def customer_orders(uid, chat_id):
    with db_lock, db() as con:
        rows = con.execute("""SELECT o.*,p.title FROM orders o JOIN products p
            ON p.id=o.product_id WHERE o.user_id=? ORDER BY o.id DESC LIMIT 15""",
            (uid,)).fetchall()
    if not rows:
        send(chat_id, "🧾 Пока нет покупок. Выбери товар в каталоге, чтобы начать!", main_keyboard())
        return
    lines = ["🧾 <b>История покупок</b>"]
    for r in rows:
        lines.append(f"\n<b>{esc(r['title'])}</b>\n"
                     f"Сумма: {r['total']:.2f} {CURRENCY}\n"
                     f"Статус: {status_label(r['status'], r['paid_at'])}")
        if r["delivery_text"]:
            lines.append(f"\nДанные: {esc(r['delivery_text'])}")
        if r["payment_url"] and r["status"] == "pending_payment":
            lines.append(f'\n<a href="{esc(r["payment_url"])}">Перейти к оплате</a>')
    send(chat_id, "\n".join(lines), main_keyboard())


def start_add_product(uid, chat):
    set_state(uid, {"step": "add_title"})
    send(chat, "Введи название товара:")


def start_admins(chat):
    with db_lock, db() as con:
        rows = con.execute("SELECT user_id FROM admins ORDER BY user_id").fetchall()
    body = "👥 <b>Администраторы</b>\n\n" + "\n".join(
        f"• <code>{r['user_id']}</code>" +
        (" — владелец" if r["user_id"] == OWNER_ID else "") for r in rows)
    send(chat, body, {"inline_keyboard": [
        [{"text": "➕ Добавить", "callback_data": "admins:add"}],
        [{"text": "➖ Удалить", "callback_data": "admins:remove"}],
        [{"text": "↩️ Назад", "callback_data": "adm:home"}]
    ]})


def save_product(uid, chat):
    s = get_state(uid)
    if not s:
        return
    with db_lock, db() as con:
        cur = con.execute("""INSERT INTO products(title,description,price,category,photo_file_id,
            delivery_mode,active,created_at) VALUES(?,?,?,?,?,?,1,?)""",
            (s["title"], s["description"], s["price"], s["category"],
             s.get("photo"), s["mode"], now()))
        pid = cur.lastrowid
    pop_state(uid)
    send(chat, f"✅ Товар #{pid} добавлен!", admin_keyboard())
    if s["mode"] in ("auto", "both"):
        set_state(uid, {"step": "stock_upload", "product_id": pid})
        send(chat, "Загрузи цифровые коды/данные: каждый с новой строки. Если пока нет — напиши «нет».")


def broadcast_worker(chat, text):
    with db_lock, db() as con:
        users = [r["user_id"] for r in con.execute("SELECT user_id FROM shop_users")]
    sent = 0
    for uid in users:
        if send(uid, "📣 <b>Объявление</b>\n\n" + esc(text)).get("ok"):
            sent += 1
        time.sleep(0.035)
    send(chat, f"Рассылка завершена. Отправлено: {sent}", admin_keyboard())


def process_text(msg):
    user = msg["from"]
    uid = user["id"]
    chat = msg["chat"]["id"]
    text = msg.get("text", "").strip()
    with db_lock, db() as con:
        con.execute("""INSERT INTO shop_users(user_id,username,first_name,created_at,last_seen)
            VALUES(?,?,?,?,?) ON CONFLICT(user_id) DO UPDATE SET username=excluded.username,
            first_name=excluded.first_name,last_seen=excluded.last_seen""",
            (uid, user.get("username"), user.get("first_name", ""), now(), now()))
        con.execute("INSERT OR IGNORE INTO wallets(user_id,balance_usdt) VALUES(?, '0.00')", (uid,))
    if text.startswith("/start"):
        args = text.split(maxsplit=1)
        if len(args) == 2 and args[1].startswith("ref_"):
            try:
                referrer_id = int(args[1][4:])
            except ValueError:
                referrer_id = 0
            if referrer_id and referrer_id != uid:
                with db_lock, db() as con:
                    # Referral attribution is immutable: first valid referrer wins.
                    inviter_exists = con.execute(
                        "SELECT 1 FROM shop_users WHERE user_id=?", (referrer_id,)
                    ).fetchone()
                    if inviter_exists:
                        con.execute("""INSERT OR IGNORE INTO referrals
                            (referred_user_id,referrer_user_id,created_at,reward_usdt)
                            VALUES(?,?,?,?)""",
                            (uid, referrer_id, now(), format(REFERRAL_REWARD_USDT, '.2f')))
        send(chat, "🛒 <b>Каталог товаров</b>", main_keyboard())
        show_categories(chat)
        return
    if text == "/admin" and is_admin(uid):
        send(chat, "⚙️ <b>Панель администратора</b>", admin_keyboard())
        return
    if text in ("🛍 Каталог", "🛒 Каталог товаров", "Каталог товаров"):
        catalog(chat)
        return
    if text in ("📦 Мои заказы", "🧾 Мои покупки"):
        customer_orders(uid, chat)
        return
    if text in ("👤 Профиль", "Профиль"):
        show_profile(uid, chat)
        return
    if text in ("ℹ️ Информация", "Информация", "ℹ️ Помощь"):
        show_information(chat)
        return
    if text in ("🫀 Наши проекты", "Наши проекты"):
        show_projects(chat)
        return

    state = get_state(uid)
    if not state:
        return
    step = state["step"]
    if step == "deposit_amount":
        try:
            amount = Decimal(text.replace(",", "."))
            if not amount.is_finite() or amount < MIN_DEPOSIT_USDT or amount > MAX_DEPOSIT_USDT:
                raise InvalidOperation()
            if amount.as_tuple().exponent < -2:
                raise InvalidOperation()
        except (InvalidOperation, ValueError):
            send(chat, f"Введи сумму от {MIN_DEPOSIT_USDT:.2f} до {MAX_DEPOSIT_USDT:.2f} USDT, максимум 2 знака после запятой.")
            return
        pop_state(uid)
        set_state(uid, {"step": "deposit_payment_method", "amount": format(amount, ".2f")})
        send(chat, f"💳 <b>Выбери способ пополнения</b>\n\nСумма: <b>{amount:.2f} USDT</b>",
             {"inline_keyboard": [
                 [{"text": "🚀 xRocket", "callback_data": "depositpay:xrocket"}],
                 [{"text": "🤖 Crypto Bot", "callback_data": "depositpay:crypto"}]
             ]})
        return
    if step == "add_title":
        state["title"] = text
        state["step"] = "add_description"
        send(chat, "Отправь описание товара:")
    elif step == "add_description":
        state["description"] = text
        state["step"] = "add_price"
        send(chat, "Введи цену числом, например 5 или 2.50:")
    elif step == "add_price":
        try:
            price = Decimal(text.replace(",", "."))
            if not price.is_finite() or price <= 0:
                raise InvalidOperation()
        except Exception:
            send(chat, "Цена должна быть числом больше нуля. Попробуй ещё раз:")
            return
        state["price"] = float(price)
        state["step"] = "add_category"
        send(chat, "Выбери категорию товара:", {
            "inline_keyboard": [
                [{"text": name, "callback_data": f"admincat:{i}"}]
                for i, name in enumerate(PRODUCT_CATEGORIES)
            ] + [[{"text": "📁 Без категории", "callback_data": "admincat:none"}]]
        })
    elif step == "add_category":
        state["category"] = text or "Без категории"
        state["step"] = "add_mode"
        send(chat, "Выбери способ выдачи:", {"inline_keyboard": [
            [{"text": "🤖 Автоматически", "callback_data": "mode:auto"}],
            [{"text": "👤 Вручную", "callback_data": "mode:manual"}],
            [{"text": "🔀 Оба варианта", "callback_data": "mode:both"}]]})
    elif step == "add_photo":
        if text.lower() == "пропустить":
            state["photo"] = None
            save_product(uid, chat)
        else:
            send(chat, "Пришли фото или напиши «пропустить».")
    elif step == "stock_upload":
        if text.lower() in ("нет", "пока нет", "пропустить"):
            pop_state(uid)
            send(chat, "Коды можно загрузить позже через «Товары».", admin_keyboard())
            return
        lines = [line.strip() for line in text.splitlines() if line.strip()]
        with db_lock, db() as con:
            for item in lines:
                con.execute("""INSERT INTO stock(product_id,payload,status,created_at)
                    VALUES(?,?,'available',?)""", (state["product_id"], item, now()))
        pop_state(uid)
        send(chat, f"✅ Загружено кодов: {len(lines)}", admin_keyboard())
    elif step == "broadcast":
        pop_state(uid)
        broadcast_pool.submit(broadcast_worker, chat, text)
        send(chat, "📣 Рассылка запущена в фоновом режиме.", admin_keyboard())
    elif step == "manual_delivery":
        deliver_order(state["order_id"], text, chat)
        pop_state(uid)
    elif step in ("admin_add", "admin_remove"):
        if uid != OWNER_ID:
            pop_state(uid)
            send(chat, "Недостаточно прав.")
            return
        if not text.isdigit():
            send(chat, "Нужен числовой Telegram ID.")
            return
        target = int(text)
        if target == OWNER_ID:
            send(chat, "Это владелец магазина.")
            return
        if step == "admin_add":
            with db_lock, db() as con:
                con.execute("INSERT OR IGNORE INTO admins(user_id,added_by,added_at) VALUES(?,?,?)",
                            (target, uid, now()))
            pop_state(uid)
            send(chat, f"✅ Администратор <code>{target}</code> добавлен.", admin_keyboard())
        else:
            with db_lock, db() as con:
                cur = con.execute("DELETE FROM admins WHERE user_id=?", (target,))
            pop_state(uid)
            send(chat, "✅ Администратор удалён." if cur.rowcount else
                 "Такого администратора нет.", admin_keyboard())
    elif step == "edit_title":
        with db_lock, db() as con:
            con.execute("UPDATE products SET title=? WHERE id=?",
                        (text, state["product_id"]))
        pop_state(uid)
        send(chat, "✅ Название обновлено.", admin_keyboard())
    elif step == "edit_description":
        with db_lock, db() as con:
            con.execute("UPDATE products SET description=? WHERE id=?",
                        (text, state["product_id"]))
        pop_state(uid)
        send(chat, "✅ Описание обновлено.", admin_keyboard())
    elif step == "edit_price":
        try:
            price = Decimal(text.replace(",", "."))
            if not price.is_finite() or price <= 0:
                raise InvalidOperation()
        except Exception:
            send(chat, "Введи корректную цену больше нуля:")
            return
        with db_lock, db() as con:
            con.execute("UPDATE products SET price=? WHERE id=?",
                        (float(price), state["product_id"]))
        pop_state(uid)
        send(chat, "✅ Цена обновлена.", admin_keyboard())


def product_admin_card(chat, p):
    available = stock_count(p["id"])
    body = (f"<b>#{p['id']} {esc(p['title'])}</b>\n"
            f"{p['price']:.2f} {CURRENCY} · {p['delivery_mode']} · "
            f"{'активен' if p['active'] else 'скрыт'}\n"
            f"Свободных кодов: {available}")
    buttons = [
        [{"text": "✏️ Название", "callback_data": f"editname:{p['id']}"},
         {"text": "📝 Описание", "callback_data": f"editdesc:{p['id']}"}],
        [{"text": "💰 Цена", "callback_data": f"editprice:{p['id']}"},
         {"text": "➕ Загрузить коды", "callback_data": f"stock:{p['id']}"}],
        [{"text": "👁 Скрыть" if p["active"] else "👁 Опубликовать",
          "callback_data": f"toggle:{p['id']}"}],
        [{"text": "🗑 Удалить", "callback_data": f"delete:{p['id']}"}]
    ]
    send(chat, body, {"inline_keyboard": buttons})


def show_products_to_delete(chat, message_id=None):
    with db_lock, db() as con:
        products = con.execute(
            "SELECT id,title,price,active FROM products ORDER BY id DESC"
        ).fetchall()
    if not products:
        update_screen(chat, message_id, "🗑 <b>Удаление товаров</b>\\n\\nТоваров пока нет.",
                      {"inline_keyboard": [[{"text": "↩️ Назад", "callback_data": "adm:home"}]]})
        return
    rows = []
    for p in products:
        status = "активен" if p["active"] else "скрыт"
        label = f"🗑 #{p['id']} {p['title']} · {p['price']:.2f} USDT · {status}"
        rows.append([{"text": label[:60], "callback_data": f"delete:{p['id']}"}])
    rows.append([{"text": "↩️ Назад", "callback_data": "adm:home"}])
    update_screen(chat, message_id,
                  "🗑 <b>Выбери конкретный товар для удаления:</b>",
                  {"inline_keyboard": rows})


def delete_product(chat, pid):
    with db_lock, db() as con:
        p = con.execute("SELECT * FROM products WHERE id=?", (pid,)).fetchone()
        if not p:
            send(chat, "Товар уже удалён.")
            return
        order_count = con.execute(
            "SELECT COUNT(*) n FROM orders WHERE product_id=?", (pid,)
        ).fetchone()["n"]
        if order_count:
            # Keep order history and foreign-key references intact.
            con.execute("UPDATE products SET active=0 WHERE id=?", (pid,))
            send(chat, f"✅ Товар #{pid} удалён из каталога (архивирован), "
                       f"история {order_count} заказов сохранена.")
        else:
            con.execute("DELETE FROM stock WHERE product_id=?", (pid,))
            con.execute("DELETE FROM products WHERE id=?", (pid,))
            send(chat, f"✅ Товар #{pid} полностью удалён.")


def handle_callback(q):
    data = q.get("data", "")
    uid = q["from"]["id"]
    chat = q["message"]["chat"]["id"]
    message_id = q["message"]["message_id"]
    old_is_photo = bool(q["message"].get("photo"))
    answer_cb(q["id"])

    if data.startswith("depositpay:"):
        state = get_state(uid)
        if not state or state.get("step") != "deposit_payment_method":
            send(chat, "Сессия пополнения истекла. Начни пополнение заново.")
            return
        provider = data.split(":", 1)[1]
        amount = Decimal(state["amount"])
        pop_state(uid)
        if provider == "crypto":
            pay_url, error = create_crypto_deposit_invoice(uid, amount)
            provider_name = "Crypto Bot"
        elif provider == "xrocket":
            pay_url, error = create_deposit_invoice(uid, amount)
            provider_name = "xRocket"
        else:
            return
        if error:
            send(chat, f"⚠️ Не удалось создать счёт {provider_name}.\n{error}")
            return
        send(chat, f"💳 <b>Счёт на пополнение создан</b>\n\nСумма: <b>{amount:.2f} USDT</b>\nСпособ: <b>{provider_name}</b>\nБаланс зачислится после подтверждения оплаты.",
             {"inline_keyboard": [[{"text": f"💎 Оплатить через {provider_name}", "url": pay_url}]]})
        return

    if data.startswith("payorder:"):
        try:
            _, provider, order_text = data.split(":", 2)
            order_id = int(order_text)
        except (ValueError, TypeError):
            return
        with db_lock, db() as con:
            order = con.execute("SELECT user_id,status FROM orders WHERE id=?", (order_id,)).fetchone()
        if not order or order["user_id"] != uid or order["status"] != "pending_payment":
            send(chat, "Этот заказ уже недоступен для оплаты.")
            return
        if provider == "crypto":
            pay_url, error = create_crypto_order_invoice(order_id)
            provider_name = "Crypto Bot"
        elif provider == "xrocket":
            pay_url, error = create_xrocket_invoice(order_id)
            provider_name = "xRocket"
        else:
            return
        if error:
            send(chat, f"⚠️ Не удалось создать счёт {provider_name}.\n{error}")
            show_order_admin(order_id)
            return
        send(chat, f"🧾 <b>Счёт создан!</b>\nСпособ оплаты: <b>{provider_name}</b>\nЗаказ будет засчитан только после подтверждения платежа.",
             {"inline_keyboard": [[{"text": f"💳 Оплатить через {provider_name}", "url": pay_url}]]})
        show_order_admin(order_id)
        return

    if data.startswith("profile:"):
        profile_action(uid, chat, data.split(":", 1)[1])
        return
    if data.startswith("info:"):
        information_action(chat, data.split(":", 1)[1])
        return

    if data == "shop:home":
        send(chat, f"👋 <b>{esc(BOT_NAME)}</b>\nВыбери раздел в меню ниже.", main_keyboard())
        return
    if data == "shop:categories":
        show_categories(chat, message_id, old_is_photo)
        return
    if data == "wallet:menu":
        show_wallet_bank_menu(chat, message_id, old_is_photo)
        return
    if data == "shop:orders":
        customer_orders(uid, chat)
        return
    if data.startswith("shopcat:"):
        try:
            category = CATEGORIES[int(data.split(":", 1)[1])]
        except (ValueError, IndexError):
            return
        if category == "👛 Кошельки | Банки":
            show_wallet_bank_menu(chat, message_id, old_is_photo)
        else:
            show_category_products(chat, category, message_id=message_id,
                                   old_is_photo=old_is_photo)
        return
    if data.startswith("walletcat:"):
        subcategory = data.split(":", 1)[1]
        if subcategory == "bankru":
            show_category_products(chat, "🏦 Банки | RU", "wallet:menu",
                                   message_id, old_is_photo)
        elif subcategory == "wallets":
            show_category_products(chat, "👛 Кошельки", "wallet:menu",
                                   message_id, old_is_photo)
        return

    if data.startswith("product:"):
        try:
            pid = int(data.split(":", 1)[1])
        except ValueError:
            return
        show_product_details(chat, pid, message_id, old_is_photo)
        return

    if data.startswith("backproduct:"):
        try:
            pid = int(data.split(":", 1)[1])
        except ValueError:
            return
        product = get_product(pid, active_only=False)
        if not product:
            show_categories(chat, message_id, old_is_photo)
            return
        back = ("wallet:menu" if product["category"] in
                ("🏦 Банки | RU", "👛 Кошельки") else "shop:categories")
        show_category_products(chat, product["category"], back,
                               message_id, old_is_photo)
        return

    if data.startswith("buy:"):
        try:
            pid = int(data.split(":")[1])
        except ValueError:
            return
        order_id, error = create_order(q["from"], pid)
        if error:
            send(chat, error)
            return
        send(chat, f"🧾 <b>Заказ #{order_id} создан</b>\n\nВыбери способ оплаты:",
             {"inline_keyboard": [
                 [{"text": "🚀 Оплатить через xRocket", "callback_data": f"payorder:xrocket:{order_id}"}],
                 [{"text": "🤖 Оплатить через Crypto Bot", "callback_data": f"payorder:crypto:{order_id}"}]
             ]})
        show_order_admin(order_id)
        return

    if not is_admin(uid):
        return
    if data.startswith("admincat:"):
        state = get_state(uid)
        if not state or state.get("step") != "add_category":
            return
        choice = data.split(":", 1)[1]
        if choice == "none":
            state["category"] = "Без категории"
        else:
            try:
                state["category"] = PRODUCT_CATEGORIES[int(choice)]
            except (ValueError, IndexError):
                return
        state["step"] = "add_mode"
        send(chat, "Выбери способ выдачи:", {"inline_keyboard": [
            [{"text": "🤖 Автоматически", "callback_data": "mode:auto"}],
            [{"text": "👤 Вручную", "callback_data": "mode:manual"}],
            [{"text": "🔀 Оба варианта", "callback_data": "mode:both"}]]})
    elif data == "adm:home":
        send(chat, "⚙️ <b>Панель администратора</b>", admin_keyboard())
    elif data == "adm:add":
        start_add_product(uid, chat)
    elif data == "adm:admins":
        if uid == OWNER_ID:
            start_admins(chat)
    elif data == "admins:add":
        if uid == OWNER_ID:
            set_state(uid, {"step": "admin_add"})
            send(chat, "Введи числовой Telegram ID нового администратора:")
    elif data == "admins:remove":
        if uid == OWNER_ID:
            set_state(uid, {"step": "admin_remove"})
            send(chat, "Введи Telegram ID администратора, которого нужно удалить:")
    elif data == "adm:delete_products":
        show_products_to_delete(chat, message_id)
    elif data == "adm:products":
        with db_lock, db() as con:
            products = con.execute("SELECT * FROM products ORDER BY id DESC").fetchall()
        if not products:
            send(chat, "Товаров пока нет.")
        for p in products:
            product_admin_card(chat, p)
    elif data == "adm:orders":
        with db_lock, db() as con:
            rows = con.execute("""SELECT o.id,o.total,o.status,o.paid_at,o.user_id,p.title
                FROM orders o JOIN products p ON p.id=o.product_id
                ORDER BY o.id DESC LIMIT 20""").fetchall()
        if not rows:
            send(chat, "Покупок пока нет.")
        for r in rows:
            buttons = [{"text": "Подробнее", "callback_data": f"order:{r['id']}"}]
            if r["status"] == "paid_waiting_delivery" and r["paid_at"]:
                buttons.append({"text": "Выдать", "callback_data": f"deliver:{r['id']}"})
            send(chat, f"🛍 <b>{esc(r['title'])}</b>\n"
                       f"{r['total']:.2f} {CURRENCY} · {status_label(r['status'], r['paid_at'])}\n"
                       f"Покупатель: <code>{r['user_id']}</code>",
                 {"inline_keyboard": [buttons]})
    elif data == "adm:broadcast":
        set_state(uid, {"step": "broadcast"})
        send(chat, "Отправь текст объявления:")
    elif data == "adm:stats":
        with db_lock, db() as con:
            p = con.execute("SELECT COUNT(*) n FROM products WHERE active=1").fetchone()["n"]
            invoices = con.execute("SELECT COUNT(*) n FROM orders WHERE invoice_id IS NOT NULL").fetchone()["n"]
            paid = con.execute("SELECT COUNT(*) n FROM orders WHERE paid_at IS NOT NULL").fetchone()["n"]
            rev = con.execute("SELECT COALESCE(SUM(total),0) s FROM orders WHERE paid_at IS NOT NULL").fetchone()["s"]
            buyers = con.execute("SELECT COUNT(DISTINCT user_id) n FROM orders WHERE paid_at IS NOT NULL").fetchone()["n"]
            waiting = con.execute("SELECT COUNT(*) n FROM orders WHERE status='pending_payment' AND paid_at IS NULL AND invoice_id IS NOT NULL").fetchone()["n"]
            delivery = con.execute("SELECT COUNT(*) n FROM orders WHERE status='paid_waiting_delivery' AND paid_at IS NOT NULL").fetchone()["n"]
        send(chat, f"📊 <b>Аналитика магазина</b>\n\n"
                   f"🛍 Активных товаров: <b>{p}</b>\n"
                   f"🧾 Создано счетов: {invoices}\n"
                   f"✅ Подтверждённых покупок: <b>{paid}</b>\n"
                   f"👥 Реальных покупателей: {buyers}\n"
                   f"💰 Выручка: <b>{rev:.2f} {CURRENCY}</b>\n\n"
                   f"⏳ Ожидают оплаты: {waiting}\n"
                   f"📦 Оплачено, ожидает выдачу: {delivery}\n\n"
                   f"<i>В покупки и выручку входят только счета с подтверждённой оплатой.</i>")
    elif data.startswith("mode:"):
        s = get_state(uid)
        if not s or s.get("step") != "add_mode":
            return
        s["mode"] = data.split(":")[1]
        s["step"] = "add_photo"
        send(chat, "Отправь фото товара или напиши «пропустить».")
    elif data.startswith("stock:"):
        pid = int(data.split(":")[1])
        if not get_product(pid, active_only=False):
            send(chat, "Товар не найден.")
            return
        set_state(uid, {"step": "stock_upload", "product_id": pid})
        send(chat, "Отправь коды/данные, каждый с новой строки:")
    elif data.startswith("toggle:"):
        pid = int(data.split(":")[1])
        with db_lock, db() as con:
            con.execute("UPDATE products SET active=CASE active WHEN 1 THEN 0 ELSE 1 END WHERE id=?",
                        (pid,))
        send(chat, "Статус товара изменён.")
    elif data.startswith("delete:"):
        pid = int(data.split(":")[1])
        update_screen(chat, message_id, f"Точно удалить товар #{pid}?",
                      {"inline_keyboard": [
                          [{"text": "Да, удалить", "callback_data": f"deleteyes:{pid}"},
                           {"text": "Отмена", "callback_data": "adm:delete_products"}]]},
                      old_is_photo)
    elif data.startswith("deleteyes:"):
        delete_product(chat, int(data.split(":")[1]))
        show_products_to_delete(chat, message_id)
    elif data.startswith("editname:"):
        pid = int(data.split(":")[1])
        if get_product(pid, active_only=False):
            set_state(uid, {"step": "edit_title", "product_id": pid})
            send(chat, "Введи новое название товара:")
    elif data.startswith("editdesc:"):
        pid = int(data.split(":")[1])
        if get_product(pid, active_only=False):
            set_state(uid, {"step": "edit_description", "product_id": pid})
            send(chat, "Введи новое описание товара:")
    elif data.startswith("editprice:"):
        pid = int(data.split(":")[1])
        if get_product(pid, active_only=False):
            set_state(uid, {"step": "edit_price", "product_id": pid})
            send(chat, "Введи новую цену:")
    elif data.startswith("deliver:"):
        oid = int(data.split(":")[1])
        set_state(uid, {"step": "manual_delivery", "order_id": oid})
        send(chat, "Отправь текст или данные товара для покупателя:")
    elif data.startswith("reject:"):
        oid = int(data.split(":")[1])
        with db_lock, db() as con:
            row = con.execute("SELECT user_id,status FROM orders WHERE id=?", (oid,)).fetchone()
            if row and row["status"] == "pending_payment":
                con.execute("UPDATE orders SET status='rejected',updated_at=? WHERE id=?",
                            (now(), oid))
                send(row["user_id"], "❌ Неоплаченный счёт отменён.")
        send(chat, "Неоплаченный счёт отменён." if row else "Покупка не найдена.")
    elif data.startswith("order:"):
        show_order_admin(int(data.split(":")[1]))


def verify_xrocket_signature(headers, raw_body):
    secret = XROCKET_WEBHOOK_SECRET
    if not secret or secret.startswith("PASTE_"):
        return False
    signature = headers.get("Signature")
    version = headers.get("Signature-Version")
    timestamp = headers.get("Signature-Timestamp")
    if not signature or version != "v1" or not timestamp:
        return False
    try:
        ts = int(timestamp)
    except ValueError:
        return False
    if abs(int(time.time() * 1000) - ts) > 300000:
        return False
    expected = hmac.new(secret.encode(), timestamp.encode() + b"." + raw_body,
                        hashlib.sha256).hexdigest()
    return hmac.compare_digest(expected, signature)


def process_xrocket_event(event):
    event_id = str(event.get("id", ""))
    data = event.get("data") or {}
    invoice = data.get("invoice") or {}
    if data.get("event") != "invoice_status_changed" or str(invoice.get("status", "")).lower() != "paid":
        return
    client_id = str(invoice.get("clientInvoiceId", ""))

    if client_id.startswith("shop_deposit_"):
        try:
            deposit_id = int(client_id.rsplit("_", 1)[1])
        except ValueError:
            return
        user_id = None
        credited_amount = None
        referral = None
        paid_count = 0
        with db_lock, db() as con:
            if event_id and con.execute("SELECT 1 FROM webhook_events WHERE event_id=?", (event_id,)).fetchone():
                return
            dep = con.execute("SELECT * FROM deposits WHERE id=?", (deposit_id,)).fetchone()
            if not dep or dep["payment_provider"] != "xrocket" or not dep["invoice_id"] or str(invoice.get("id")) != str(dep["invoice_id"]):
                log.warning("Deposit invoice id mismatch; ignoring webhook")
                return
            if dep["status"] == "paid":
                return
            try:
                actual_amount = Decimal(str(invoice.get("priceAmount", invoice.get("amount", dep["amount_usdt"]))))
                expected_amount = Decimal(dep["amount_usdt"])
            except (InvalidOperation, ValueError):
                log.error("Invalid deposit amount in xRocket webhook")
                return
            actual_currency = str(invoice.get("priceCurrency", invoice.get("currency", "USDT"))).upper()
            if actual_amount != expected_amount or actual_currency != "USDT":
                log.error("Deposit amount/currency mismatch; refusing credit")
                return

            # All balance/referral/event updates happen in one SQLite transaction.
            stamp = now()
            con.execute("UPDATE deposits SET status='paid',paid_at=?,event_id=? WHERE id=? AND status='pending'",
                        (stamp, event_id or None, deposit_id))
            if con.execute("SELECT changes()").fetchone()[0] != 1:
                return
            user_id = dep["user_id"]
            wallet = con.execute("SELECT balance_usdt FROM wallets WHERE user_id=?", (user_id,)).fetchone()
            current = Decimal(wallet["balance_usdt"] if wallet else "0")
            updated = current + expected_amount
            con.execute("INSERT OR IGNORE INTO wallets(user_id,balance_usdt) VALUES(?, '0.00')", (user_id,))
            con.execute("UPDATE wallets SET balance_usdt=? WHERE user_id=?", (format(updated.quantize(Decimal('0.01')), '.2f'), user_id))
            credited_amount = expected_amount

            referral = con.execute(
                "SELECT * FROM referrals WHERE referred_user_id=? AND rewarded_at IS NULL",
                (user_id,)
            ).fetchone()
            if referral:
                paid_count = con.execute(
                    "SELECT COUNT(*) FROM deposits WHERE user_id=? AND status='paid'", (user_id,)
                ).fetchone()[0]
                if paid_count == 1:
                    inviter_id = referral["referrer_user_id"]
                    con.execute("INSERT OR IGNORE INTO wallets(user_id,balance_usdt) VALUES(?, '0.00')", (inviter_id,))
                    inviter_wallet = con.execute("SELECT balance_usdt FROM wallets WHERE user_id=?", (inviter_id,)).fetchone()
                    inviter_new = Decimal(inviter_wallet["balance_usdt"]) + Decimal(referral["reward_usdt"])
                    con.execute("UPDATE wallets SET balance_usdt=? WHERE user_id=?",
                                (format(inviter_new.quantize(Decimal('0.01')), '.2f'), inviter_id))
                    con.execute("UPDATE referrals SET rewarded_at=? WHERE referred_user_id=? AND rewarded_at IS NULL",
                                (stamp, user_id))
                    con.execute("INSERT OR IGNORE INTO webhook_events(event_id,received_at) VALUES(?,?)",
                                (f"referral_reward_{user_id}", stamp))
            if event_id:
                con.execute("INSERT OR IGNORE INTO webhook_events(event_id,received_at) VALUES(?,?)", (event_id, stamp))

        if user_id is not None and credited_amount is not None:
            send(user_id, f"✅ <b>Баланс успешно пополнен!</b>\nЗачислено: <b>{credited_amount:.2f} USDT</b>.")
        if referral and paid_count == 1:
            send(referral["referrer_user_id"],
                 f"🎁 <b>Реферальная награда!</b>\nТебе начислено {Decimal(referral['reward_usdt']):.2f} USDT за первое пополнение приглашённого.")
        return

    # Existing paid-product invoice flow remains unchanged.
    if not client_id.startswith("shop_order_"):
        return
    try:
        order_id = int(client_id.rsplit("_", 1)[1])
    except ValueError:
        return
    with db_lock, db() as con:
        if event_id and con.execute("SELECT 1 FROM webhook_events WHERE event_id=?", (event_id,)).fetchone():
            return
        order = con.execute("SELECT status,invoice_id,paid_at,total,payment_provider FROM orders WHERE id=?", (order_id,)).fetchone()
        if not order or order["payment_provider"] != "xrocket" or not order["invoice_id"] or str(invoice.get("id")) != str(order["invoice_id"]):
            log.warning("Product invoice id missing or mismatch")
            return
        amount_value = invoice.get("priceAmount", invoice.get("amount"))
        currency_value = invoice.get("priceCurrency", invoice.get("currency"))
        if amount_value is not None:
            try:
                if Decimal(str(amount_value)) != Decimal(str(order["total"])):
                    log.error("Paid invoice amount mismatch; refusing fulfillment")
                    return
            except (InvalidOperation, ValueError):
                return
        if currency_value is not None and str(currency_value).upper() != XROCKET_CURRENCY.upper():
            log.error("Paid invoice currency mismatch; refusing fulfillment")
            return
    fulfilled = fulfill_paid_order(order_id)
    if fulfilled and event_id:
        with db_lock, db() as con:
            con.execute("INSERT OR IGNORE INTO webhook_events(event_id,received_at) VALUES(?,?)", (event_id, now()))


def process_crypto_pay_event(event):
    if event.get("update_type") != "invoice_paid":
        return
    invoice = event.get("payload") or {}
    if str(invoice.get("status", "")).lower() != "paid":
        return
    if str(invoice.get("asset", "")).upper() != CRYPTO_PAY_ASSET:
        log.warning("Crypto Pay invoice asset mismatch")
        return
    payload = str(invoice.get("payload", ""))
    event_id = f"crypto_pay_{event.get('update_id', '')}_{invoice.get('invoice_id', '')}"

    if payload.startswith("shop_deposit_"):
        try:
            deposit_id = int(payload.rsplit("_", 1)[1])
        except ValueError:
            return
        with db_lock, db() as con:
            if con.execute("SELECT 1 FROM webhook_events WHERE event_id=?", (event_id,)).fetchone():
                return
            dep = con.execute("SELECT * FROM deposits WHERE id=?", (deposit_id,)).fetchone()
            if (not dep or dep["payment_provider"] != "crypto" or dep["status"] != "pending"
                    or not dep["invoice_id"] or str(invoice.get("invoice_id")) != str(dep["invoice_id"])):
                return
            try:
                actual = Decimal(str(invoice.get("amount")))
                expected = Decimal(dep["amount_usdt"])
            except (InvalidOperation, ValueError):
                return
            if actual != expected:
                log.error("Crypto Pay deposit amount mismatch; refusing credit")
                return
            stamp = now()
            con.execute("UPDATE deposits SET status='paid',paid_at=?,event_id=? WHERE id=? AND status='pending'",
                        (stamp, event_id, deposit_id))
            if con.execute("SELECT changes()").fetchone()[0] != 1:
                return
            user_id = dep["user_id"]
            con.execute("INSERT OR IGNORE INTO wallets(user_id,balance_usdt) VALUES(?, '0.00')", (user_id,))
            wallet = con.execute("SELECT balance_usdt FROM wallets WHERE user_id=?", (user_id,)).fetchone()
            updated = Decimal(wallet["balance_usdt"]) + expected
            con.execute("UPDATE wallets SET balance_usdt=? WHERE user_id=?",
                        (format(updated.quantize(Decimal("0.01")), ".2f"), user_id))
            referral = con.execute("SELECT * FROM referrals WHERE referred_user_id=? AND rewarded_at IS NULL", (user_id,)).fetchone()
            if referral:
                paid_count = con.execute("SELECT COUNT(*) FROM deposits WHERE user_id=? AND status='paid'", (user_id,)).fetchone()[0]
                if paid_count == 1:
                    con.execute("INSERT OR IGNORE INTO wallets(user_id,balance_usdt) VALUES(?, '0.00')", (referral["referrer_user_id"],))
                    inv_wallet = con.execute("SELECT balance_usdt FROM wallets WHERE user_id=?", (referral["referrer_user_id"],)).fetchone()
                    inv_new = Decimal(inv_wallet["balance_usdt"]) + Decimal(referral["reward_usdt"])
                    con.execute("UPDATE wallets SET balance_usdt=? WHERE user_id=?",
                                (format(inv_new.quantize(Decimal("0.01")), ".2f"), referral["referrer_user_id"]))
                    con.execute("UPDATE referrals SET rewarded_at=? WHERE referred_user_id=? AND rewarded_at IS NULL", (stamp, user_id))
            con.execute("INSERT OR IGNORE INTO webhook_events(event_id,received_at) VALUES(?,?)", (event_id, stamp))
        send(user_id, f"✅ <b>Баланс успешно пополнен через Crypto Bot!</b>\nЗачислено: <b>{expected:.2f} USDT</b>.")
        if referral and paid_count == 1:
            send(referral["referrer_user_id"], f"🎁 <b>Реферальная награда!</b>\nТебе начислено {Decimal(referral['reward_usdt']):.2f} USDT за первое пополнение приглашённого.")
        return

    if payload.startswith("shop_order_"):
        try:
            order_id = int(payload.rsplit("_", 1)[1])
        except ValueError:
            return
        with db_lock, db() as con:
            if con.execute("SELECT 1 FROM webhook_events WHERE event_id=?", (event_id,)).fetchone():
                return
            order = con.execute("SELECT status,invoice_id,total,payment_provider FROM orders WHERE id=?", (order_id,)).fetchone()
            if (not order or order["payment_provider"] != "crypto" or order["status"] != "pending_payment"
                    or not order["invoice_id"] or str(invoice.get("invoice_id")) != str(order["invoice_id"])):
                return
            try:
                if Decimal(str(invoice.get("amount"))) != Decimal(str(order["total"])):
                    log.error("Crypto Pay order amount mismatch; refusing fulfillment")
                    return
            except (InvalidOperation, ValueError):
                return
        if fulfill_paid_order(order_id):
            with db_lock, db() as con:
                con.execute("INSERT OR IGNORE INTO webhook_events(event_id,received_at) VALUES(?,?)", (event_id, now()))



def poll_crypto_pay_once():
    """Check pending Crypto Pay invoices through getInvoices (no Crypto webhook)."""
    if not CRYPTO_PAY_API_TOKEN:
        return
    with db_lock, db() as con:
        order_ids = [str(r[0]) for r in con.execute(
            "SELECT invoice_id FROM orders WHERE payment_provider='crypto' "
            "AND status='pending_payment' AND paid_at IS NULL AND invoice_id IS NOT NULL"
        ).fetchall()]
        deposit_ids = [str(r[0]) for r in con.execute(
            "SELECT invoice_id FROM deposits WHERE payment_provider='crypto' "
            "AND status='pending' AND invoice_id IS NOT NULL"
        ).fetchall()]
    invoice_ids = list(dict.fromkeys(order_ids + deposit_ids))
    # Crypto Pay accepts comma-separated invoice IDs. Keep batches conservative.
    for pos in range(0, len(invoice_ids), 100):
        batch = invoice_ids[pos:pos + 100]
        result, error = crypto_pay_request("getInvoices", {
            "asset": CRYPTO_PAY_ASSET,
            "invoice_ids": ",".join(batch),
            "count": len(batch)
        })
        if error:
            log.warning("Crypto Pay invoice polling failed: %s", error)
            continue
        items = (result or {}).get("items", []) if isinstance(result, dict) else []
        for invoice in items:
            if str(invoice.get("status", "")).lower() != "paid":
                continue
            # Reuse the same amount/provider/ID checks and atomic one-time credit
            # used by webhook processing. The synthetic ID makes retries safe.
            synthetic_event = {
                "update_type": "invoice_paid",
                "update_id": f"poll_{invoice.get('invoice_id')}",
                "payload": invoice
            }
            try:
                process_crypto_pay_event(synthetic_event)
            except Exception:
                log.exception("Crypto Pay polling invoice processing failed: %s",
                              invoice.get("invoice_id"))


def start_crypto_pay_poller():
    if not CRYPTO_PAY_API_TOKEN or CRYPTO_PAY_API_TOKEN.startswith("PASTE_"):
        log.warning("Crypto Pay polling disabled: set CRYPTO_PAY_API_TOKEN.")
        return

    def worker():
        while True:
            try:
                poll_crypto_pay_once()
            except Exception:
                log.exception("Crypto Pay polling loop failed")
            time.sleep(10)

    threading.Thread(target=worker, daemon=True, name="crypto-pay-poller").start()
    log.info("Crypto Pay invoice polling started (10-second interval); no Crypto webhook required.")


class WebhookHandler(BaseHTTPRequestHandler):
    def do_POST(self):
        is_xrocket = self.path == XROCKET_WEBHOOK_PATH
        if not is_xrocket:
            self.send_response(404)
            self.end_headers()
            return
        try:
            length = int(self.headers.get("Content-Length", "0"))
        except ValueError:
            length = 0
        if length <= 0 or length > 1024 * 1024:
            self.send_response(400)
            self.end_headers()
            return
        raw = self.rfile.read(length)
        if is_xrocket and not verify_xrocket_signature(self.headers, raw):
            self.send_response(401)
            self.end_headers()
            return
        try:
            event = json.loads(raw.decode("utf-8"))
            process_xrocket_event(event)
        except Exception:
            log.exception("Webhook processing error")
            self.send_response(500)
            self.end_headers()
            return
        self.send_response(200)
        self.end_headers()

    def log_message(self, fmt, *args):
        log.info("Webhook: " + fmt, *args)


def start_webhook_server():
    xrocket_ready = bool(XROCKET_WEBHOOK_SECRET and not XROCKET_WEBHOOK_SECRET.startswith("PASTE_"))
    if not xrocket_ready:
        log.warning("xRocket webhook listener disabled: configure XROCKET_WEBHOOK_SECRET.")
        return
    server = ThreadingHTTPServer((XROCKET_WEBHOOK_HOST, XROCKET_WEBHOOK_PORT), WebhookHandler)
    threading.Thread(target=server.serve_forever, daemon=True).start()
    log.info("Webhook listener started on port %s", XROCKET_WEBHOOK_PORT)


def main():
    if not BOT_TOKEN or BOT_TOKEN.startswith("PASTE_"):
        print("Открой файл и вставь НОВЫЙ токен Telegram в BOT_TOKEN.")
        return
    init_db()
    me = tg("getMe", timeout=12)
    if not me.get("ok"):
        print("Не удалось подключиться к Telegram. Проверь BOT_TOKEN.")
        return
    global BOT_USERNAME
    BOT_USERNAME = me["result"].get("username", "")
    start_webhook_server()  # xRocket only; Crypto Pay uses API polling.
    start_crypto_pay_poller()
    print(f"Бот @{me['result']['username']} запущен. Ctrl+C для остановки.")
    offset = 0
    while True:
        try:
            response = http.get(TG_API + "getUpdates",
                params={"timeout": POLL_TIMEOUT, "offset": offset,
                        "allowed_updates": json.dumps(["message", "callback_query"])},
                timeout=POLL_TIMEOUT + 8)
            result = response.json()
            if not result.get("ok"):
                log.warning("getUpdates returned error: %s", result)
                time.sleep(2)
                continue
            for update in result.get("result", []):
                offset = update["update_id"] + 1
                try:
                    if "message" in update:
                        msg = update["message"]
                        uid = msg.get("from", {}).get("id")
                        if "text" in msg:
                            process_text(msg)
                        elif (msg.get("photo") and uid in user_states
                              and get_state(uid).get("step") == "add_photo"
                              and is_admin(uid)):
                            get_state(uid)["photo"] = msg["photo"][-1]["file_id"]
                            save_product(uid, msg["chat"]["id"])
                    elif "callback_query" in update:
                        handle_callback(update["callback_query"])
                except Exception:
                    log.exception("Update processing failed: %s", update.get("update_id"))
        except KeyboardInterrupt:
            print("Бот остановлен.")
            break
        except Exception:
            log.exception("Polling loop error")
            time.sleep(2)


if __name__ == "__main__":
    main()
