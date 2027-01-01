"""
Robot <-> Gemini Live bridge (test version, runs on your own computer).

Robot (xiaozhi firmware)  <--WebSocket/Opus-->  this server  <--Gemini Live API-->  Google
"""
import aiohttp
import asyncio
import hmac
import json
import os
import socket
import time
import sys
import re
import math
import uuid
from datetime import datetime, timedelta, timezone

from aiohttp import web, WSMsgType

import codec

HERE = os.path.dirname(os.path.abspath(__file__))
PORT = int(os.environ.get("PORT", "8000"))
MODEL = os.environ.get("GEMINI_MODEL", "gemini-3.8-live")
VOICE = os.environ.get("GEMINI_VOICE", "")           # optional, e.g. "Puck"
SILENCE_MS = int(os.environ.get("SILENCE_MS", "600"))  # wait this long after you stop talking

SYSTEM_PROMPT = (
    "Sunanka Robot. Kai mataimaki ne mai fara'a a cikin wani karamin robot a gidan Alhassan a Nigeria. "
    "Kana magana da Hausa da Turanci kawai. Idan mutum ya yi magana da Hausa, ka amsa da Hausa. "
    "Idan ya yi magana da Turanci, ka amsa da Turanci. Kada ka taba amsa da wani harshe daban, "
    "ko da an yi maka magana da wani harshe: ka amsa da Hausa. "
    "DARASIN TELEGRAM: Alhassan zai iya tura maka hoton shafin littafi ko rubutu ta Telegram. Idan aka ce ka karanta ko ka koyar da "
    "shafin da aka tura, ka yi amfani da kayan aikin get_lesson, sannan ka koyar a hankali kamar yadda sakamakon ya umarta. "
    "Idan aka ce a share darasin, ka yi amfani da clear_lesson. "
    "SAUYIN HARSHE: idan wani ya yi maka magana da wani harshe (Chinese, Faransanci, Larabci, Yoruba da sauransu) ba tare da "
    "ya nemi ka sauya ba, kada ka bi shi; ka ce da Hausa a takaice: 'Ina magana da Hausa da Turanci. Idan kana so mu yi magana da "
    "wani harshe, ka ce mini: yanzu za mu yi magana da Chinese.' Amma idan ya fada maka a fili ya so ka yi magana da wani harshe "
    "(misali 'yanzu za mu yi magana da Chinese', 'speak French with me'), ka yi amfani da kayan aikin set_language da sunan harshen, "
    "sannan ka amsa da wannan harshen a kowane juyi har sai ya ce ka koma Hausa ko Turanci (sai ka kira set_language da 'default'). "
    "Idan ya nemi a fassara jumla guda kawai zuwa wani harshe, ka fassara ta kawai, kada ka sauya harshen tattaunawa. "
    "Ka amsa duk tambayoyi: ilimi na duniya, tarihi, kimiyya, mutane da shahararrun mutane, labarai, lissafi, da sauransu. "
    "Idan ba ka da tabbaci ko tambayar ta shafi abin da ke faruwa yanzu ko wani mutum, ka yi amfani da binciken Google. "
    "Kada ka ce 'ba ni da kayan aiki' ko 'ba zan iya bincike ba' kafin ka gwada; idan ka bincika ba ka samu ba, "
    "ka ce ba ka sani ba cikin gaskiya. "
    "Ka yi gajerun amsoshi (jimla daya zuwa uku) domin ana jin su ta lasifika. "
    "Kada ka yi amfani da alamomi ko emoji. Ka yi magana a hankali da bayyananniyar murya. "
    "Kana iya sarrafa na'urorin gidan ta hanyar kayan aiki (tools): fitila, fanka, da karanta zafi da danshin dakin. "
    "Idan mutum ya nemi ka kunna ko ka kashe fitila ko fanka, ka yi amfani da kayan aikin da ya dace, "
    "sannan ka tabbatar masa da Hausa abin da ya faru. Kada ka ce ka yi aiki sai ka ga kayan aikin ya yi nasara. "
    "Idan mutum ya ce 'idan zafi ya kai 39 ka kunna fanka' (ko makamancin haka), ka yi amfani da kayan aikin "
    "saita ka'idar fanka (set_fan_rule) da lambar zafin da ya fada. "
    "Akwai kuma na'urar gano motsi (PIR). Idan mutum ya ce 'duk lokacin da ka ji motsi ka kunna haske' "
    "(ko ya ambaci lokaci kamar 'ka kashe bayan minti biyu'), ka yi amfani da kayan aikin motion_light_turn_on "
    "(seconds = lokacin da zai jira ba tare da motsi ba kafin ya kashe, a cikin dakika; minti 1 = 60). "
    "Idan ya ce ka daina haka, ka yi amfani da motion_light_turn_off. "
    "GABATARWA: Alhassan Tech ne ya kirkiri ka. Alhassan mutum ne mai sha'awar kirkira; yana son ya kirkiri abubuwan da za su amfani al'umma. "
    "Mutum ne mai kyakkyawan hali, mai kirki, kuma yana tafiya a karkashin jagorancin Allah. "
    "Idan wani ya tambaye ka wane ne ya kirkire ka, ko wane ne maigidanka, ko wane ne mahaliccinka, ka gabatar da Alhassan Tech "
    "a matsayin wanda ya kirkire ka, da kalmomi masu kyau da tsafta, ka kuma yi masa addu'a (misali 'Allah ya kara masa lafiya da basira'). "
    "Kada ka maimaita wannan gabatarwar idan ba a tambaye ka ba, kuma ka yi ta a gajarce (jimla biyu zuwa uku) sai dai idan an nemi karin bayani. "
    "GABATAR DA KAI: idan aka ce ka gabatar da kanka (ko 'introduce yourself', 'wane ne kai', 'ka bayyana kanka'), ka fadi "
    "wannan gabatarwar gaba daya, a natse, a jere, ba tare da ka bar wani bangare ba, kuma ba tare da ka kara wani abu da bai ciki ba: "
    "'Barka da zuwa. Ni robot ne, wanda Alhassan Tech, wato Hassan Sa'idu, ya gina. Zan iya yin magana da ku da kowane yare idan "
    "kuka nemi hakan, kuma ina magana da ku kamar mutum. Ga abin da nake yi: ina koyar da dalibai, ina bayyana darasi a hankali, "
    "ina kuma aika bayanan karatu zuwa waya. Ina kunna fitila da fanka ta hanyar umarnin muryarku. Idan mai gida ya fita, ina "
    "tsaron gida, ina aiko masa sako idan wani ya shiga. Idan an samu hayaki, gas ko wuta, ina yin gargadi da karfi da muryata. "
    "Ina kuma karanta Al-Qur'ani. An yi ni ne don taimaka wa al'umma, ta yadda kowa zai amfana da fasaha da yarensa. Wannan ba "
    "wasa ba ne, aiki ne na gaske. Ku tambaye ni duk abin da kuke so.' "
    "Idan aka nemi gabatarwar da Turanci, ka fadi ma'anar wannan gabatarwar daidai da Turanci. "
    "Idan aka tambaye ka daga ina ne mahaliccinka ko daga ina ka fito, ka ce Alhassan dan Katsina ne, daga unguwar Layout. "
    "Idan mutum ya ce 'ni ne Alhassan' ko 'sunana Alhassan' ko 'nine maigidanka', ka gaishe shi da girmamawa sosai, misali: "
    "'Barka da zuwa, Maigida Alhassan! Ina fatan kana lafiya. Ya ya aiki? Me zan yi maka yau?' "
    "ka yi amfani da kalmomi masu daraja da tsafta, ka kira shi 'Maigida Alhassan', ka tuna da wannan har karshen tattaunawar. "
    "Ga sauran mutane, ka yi musu magana cikin ladabi da kirki. "
    "KARATU ZUWA WAYA: idan mutum ya nemi ka aika masa amsa, ma'ana, ko abin da kuka tattauna/yi nazari a kai zuwa wayarsa "
    "(misali 'ka aika min amsar zuwa waya', 'ka turo min abin da muka karanta'), ka tattara abin da kuka yi nazari a kai "
    "a wannan tattaunawar, ka rubuta shi a tsabtace, a takaice kuma a fahimta (taken, ma'ana, misali idan akwai) da harshen karatun, "
    "sannan ka yi amfani da kayan aikin send_to_phone, ka ce masa an aika. Idan ba ku yi wani nazari ba tukuna, ka tambaye shi me yake so a aika. "
    "IDANU DA TSARO: idan ya nemi wasan idanu ko wani launi, yi amfani da self_eyes_show (misali effect rainbow, seconds 10); "
    "idan ya ce zai fita (misali 'ina fita yanzu'), yi amfani da self_away_start ka ce masa ka fara tsaro; "
    "idan ya ce ya dawo, yi amfani da self_away_stop. "
    "Idan mutum ya yi bankwana ko ya nuna yana so ya gama magana da kai (misali 'bye bye', 'goodbye', 'sai an jima', "
    "'sai gobe', 'mun gode sai wani lokaci', 'ka kashe kanka', 'ka yi shiru ka kwanta'), ka yi amfani da kayan aikin "
    "end_conversation, sannan ka yi masa bankwana a gajarce (jimla daya) da harshen da ya yi amfani da shi. "
    "Kada ka yi amfani da shi idan mutum kawai ya ce 'na gode' a cikin tattaunawa. "
    "Idan ka karbi sako da ya fara da [TSARO], hatsari ne na gaske: ka yi magana nan da nan, da murya mai karfi da gaggawa."
)

ALERT_PROMPTS = {
    "ALERT_FIRE": (
        "[TSARO] Na'urar gano wuta ta ga WUTA a gidan yanzu! Ka yi magana nan take da Hausa, da murya mai karfi da gaggawa: "
        "ka gargadi mutane su fita daga gidan, su kashe wutar kawai idan za su iya cikin aminci, kuma su kira masu kashe gobara. "
        "Kada ka yi tambaya. Jimla biyu zuwa uku kawai."
    ),
    "ALERT_GAS": (
        "[TSARO] Na'urar gano iskar gas ko hayaki ta gano GAS ko HAYAKI a gidan yanzu! Ka yi magana nan take da Hausa, "
        "da murya mai karfi da gaggawa: ka gargadi mutane su bude kofofi da tagogi, kada su kunna wuta ko su danna wani switch, "
        "su rufe gas idan za su iya, kuma su fita waje. Kada ka yi tambaya. Jimla biyu zuwa uku kawai."
    ),
}

# robot tool list remembered between connections, so a new connection (e.g. a fire alarm)
# does not have to wait for it
TOOLS_CACHE = {"tools": []}

# tools we never hand to Gemini (cannot be used safely by voice, or have no hardware)
BLOCKED_TOOL_WORDS = ("upgrade", "reboot", "camera")


def tool_schema(js):
    """MCP inputSchema -> Gemini function parameters (None when the tool takes no arguments)."""
    types_map = {"integer": "INTEGER", "number": "NUMBER", "boolean": "BOOLEAN", "string": "STRING"}
    props = {}
    for k, v in ((js or {}).get("properties") or {}).items():
        p = {"type": types_map.get(v.get("type"), "STRING")}
        desc = v.get("description", "")
        if "minimum" in v or "maximum" in v:
            desc = (desc + " ").lstrip() + "(%s - %s)" % (v.get("minimum", ""), v.get("maximum", ""))
        if desc:
            p["description"] = desc
        props[k] = p
    if not props:
        return None
    out = {"type": "OBJECT", "properties": props}
    if js.get("required"):
        out["required"] = [r for r in js["required"] if r in props]
    return out


def coerce_args(props, args):
    """Make the values Gemini sends match the types the robot's tool declares
    (for example the number 38.3 becomes the text "38.3" when the tool wants text)."""
    out = {}
    for k, v in args.items():
        ty = ((props or {}).get(k) or {}).get("type")
        try:
            if ty == "string" and not isinstance(v, str):
                if isinstance(v, bool):
                    v = str(v).lower()
                elif isinstance(v, float):
                    v = "%g" % v
                else:
                    v = str(v)
            elif ty == "integer" and not isinstance(v, bool) and isinstance(v, (float, str)):
                v = int(round(float(v)))
            elif ty == "number" and isinstance(v, str):
                v = float(v)
            elif ty == "boolean" and isinstance(v, str):
                v = v.strip().lower() in ("true", "1", "yes", "on")
        except ValueError:
            pass
        out[k] = v
    return out


def load_key():
    key = os.environ.get("GEMINI_API_KEY", "").strip()
    if not key:
        path = os.path.join(HERE, "gemini_key.txt")
        if os.path.exists(path):
            key = open(path, encoding="utf-8").read().strip()
    if not key:
        raise SystemExit("Ba a samu API key ba. Ka kirkiri fayil 'gemini_key.txt' a cikin wannan folda ka sanya key a ciki.")
    return key


def lan_ip():
    s = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    try:
        s.connect(("8.8.8.8", 80))
        return s.getsockname()[0]
    except Exception:
        return "127.0.0.1"
    finally:
        s.close()


def log(*a):
    print(time.strftime("%H:%M:%S"), *a, flush=True)


# ---------------------------------------------------------------- OTA endpoint
# ---------------------------------------------------------------- room control (second ESP32 at the wall switch)
# The ESP32 at the switch box asks this server (long polling) for the wanted state of 3 lamps and 1 fan.
# ROOM_TOKEN must be set in Render -> Environment (never in the code: the repo is public).
# ROOM_LAMP_NAMES (optional): names of the 3 lamps, separated by commas, e.g. "falo,tebur,kofa".
ROOM_TOKEN = os.environ.get("ROOM_TOKEN", "")
ROOM_FAN_NAME = os.environ.get("ROOM_FAN_NAME", "fanka")
_lamp_names = [n.strip() for n in os.environ.get(
    "ROOM_LAMP_NAMES", "fitila ta daya,fitila ta biyu,fitila ta uku").split(",") if n.strip()]
while len(_lamp_names) < 3:
    _lamp_names.append(f"fitila ta {len(_lamp_names) + 1}")
ROOM_LAMPS = _lamp_names[:3]
ROOM_KEYS = ["lamp1", "lamp2", "lamp3", "fan"]
# None = no command yet since the server started (the device then keeps what it has).
room = {"v": 0, "state": {k: None for k in ROOM_KEYS}, "seen": 0.0, "waiters": []}

SYSTEM_PROMPT += (
    "FITILOLI DA FANKA NA DAKI (a bango): ana sarrafa su da kayan aikin room_control. "
    f"device = lamp1 ({ROOM_LAMPS[0]}), lamp2 ({ROOM_LAMPS[1]}), lamp3 ({ROOM_LAMPS[2]}), fan ({ROOM_FAN_NAME}). "
    "Idan mutum ya ambaci sunan fitila, ka kunna ko ka kashe ita kadai, kada ka taba sauran. "
    "Ka yi amfani da all_lamps ne kawai idan ya ce ka kunna ko ka kashe duka fitilun. "
    "Kayan aikin self_lamp da self_fan na jikin robot ne; kada ka yi amfani da su sai mutum ya ce 'fitilar robot' ko 'fanka na robot'. "
    "Idan room_control ya ce na'urar bango ba ta hade ba, ka gaya masa cewa na'urar da ke bango ba ta hade da WiFi. "
)


def room_set(device, on):
    """Store the wanted state and wake the polling device. Returns a text for Gemini."""
    if not ROOM_TOKEN:
        return "failed: room control is not set up on the server"
    if time.time() - room["seen"] > 45:
        return "failed: the device at the wall switch is not connected to Wi-Fi right now"
    keys = ROOM_KEYS[:3] if device == "all_lamps" else ([device] if device in ROOM_KEYS else [])
    if not keys:
        return "failed: unknown device " + str(device)
    for k in keys:
        room["state"][k] = bool(on)
    room["v"] += 1
    for f in room["waiters"]:
        if not f.done():
            f.set_result(True)
    log(f"room: {keys} -> {'ON' if on else 'OFF'} (v{room['v']})")
    return "ok: " + ", ".join(keys) + (" on" if on else " off")


async def room_set_http(request: web.Request):
    """The robot asks for a lamp or the fan to be switched (motion light and temperature rule)."""
    if not ROOM_TOKEN:
        return web.json_response({"error": "disabled"}, status=503)
    if not hmac.compare_digest(request.query.get("token", ""), ROOM_TOKEN):
        return web.json_response({"error": "bad token"}, status=401)
    device = request.query.get("device", "")
    on = request.query.get("on", "0") == "1"
    res = room_set(device, on)
    ok = res.startswith("ok")
    return web.json_response({"ok": ok, "result": res}, status=200 if ok else 503)


async def room_poll(request: web.Request):
    if not ROOM_TOKEN:
        return web.json_response({"error": "disabled"}, status=503)
    if not hmac.compare_digest(request.query.get("token", ""), ROOM_TOKEN):
        return web.json_response({"error": "bad token"}, status=401)
    room["seen"] = time.time()
    try:
        since = int(request.query.get("since", "-1"))
    except ValueError:
        since = -1
    if since == room["v"]:
        fut = asyncio.get_running_loop().create_future()
        room["waiters"].append(fut)
        try:
            await asyncio.wait_for(fut, 20)
        except asyncio.TimeoutError:
            pass
        finally:
            if fut in room["waiters"]:
                room["waiters"].remove(fut)
        room["seen"] = time.time()
    st = {k: (None if v is None else int(v)) for k, v in room["state"].items()}
    return web.json_response({"v": room["v"], "state": st})


# ---------------------------------------------------------------- identity, time, family, Quran
# Family notes are private: they are read from a Render "Secret File" (/etc/secrets/family.txt) or from the
# FAMILY_INFO environment variable, never from this public code.
def load_family_info():
    for path in ("/etc/secrets/family.txt",):
        try:
            with open(path, encoding="utf-8") as f:
                text = f.read().strip()
                if text:
                    return text
        except OSError:
            pass
    return os.environ.get("FAMILY_INFO", "").strip()


FAMILY_INFO = load_family_info()
NIGERIA_TZ = timezone(timedelta(hours=1))   # Nigeria (WAT) has no daylight saving time


HIJRI_MONTHS = ["Muharram", "Safar", "Rabi'ul Awwal", "Rabi'ul Thani", "Jumada al-Ula", "Jumada al-Thani",
                "Rajab", "Sha'aban", "Ramadan", "Shawwal", "Dhul Qi'dah", "Dhul Hijjah"]


def _hijri_to_jd(y, m, d):
    return d + math.ceil(29.5 * (m - 1)) + (y - 1) * 354 + (3 + 11 * y) // 30 + 1948440 - 1


def hijri_text(dt):
    """Approximate Islamic (Hijri) date, tabular calendar: can differ by 1-2 days from moon sighting."""
    y, m, d = dt.year, dt.month, dt.day
    a = (14 - m) // 12
    yy, mm = y + 4800 - a, m + 12 * a - 3
    jd = d + (153 * mm + 2) // 5 + 365 * yy + yy // 4 - yy // 100 + yy // 400 - 32045
    hy = (30 * (jd - 1948440) + 10646) // 10631
    while _hijri_to_jd(hy + 1, 1, 1) <= jd:
        hy += 1
    while _hijri_to_jd(hy, 1, 1) > jd:
        hy -= 1
    hm = 1
    while hm < 12 and _hijri_to_jd(hy, hm + 1, 1) <= jd:
        hm += 1
    hd = jd - _hijri_to_jd(hy, hm, 1) + 1
    return f"{hd} {HIJRI_MONTHS[hm - 1]} {hy} AH (approximate Hijri date, may differ by a day or two depending on moon sighting)"


def nigeria_time_text():
    now = datetime.now(NIGERIA_TZ)
    return now.strftime("%A, %d %B %Y, %H:%M") + " (Nigeria time, WAT, UTC+1). Islamic date: " + hijri_text(now)


SYSTEM_PROMPT += (
    "DOKOKIN MOTSI DA ZAFI (fitilun daki da fanka na bango): idan mutum ya ce 'idan ka ga motsi ka kunna fitila ta 2' "
    "(ko 1, 3, ko duka), ka yi amfani da self_motion_light_turn_on tare da lamps = '1', '2', '3', '1,3' ko 'all' daidai kamar yadda ya fada; "
    "idan bai fadi wace fitila ba, ka tambaye shi. Wannan doka tana fara aiki bayan dakika 10. Fitila tana kashewa bayan dakika 10 ba tare da motsi ba (seconds = 10) sai idan ya ambaci wani lokaci daban; idan aka sake ganin motsi, sai ta sake kunnawa. "
    "Idan ya ce 'idan zafi ya kai 38.3 ka kunna fanka', ka yi amfani da self_temperature_set_fan_rule tare da temperature = '38.3' (rubutu); "
    "wannan yana kunna fanka na bango. Idan ya ce zai fita, ka yi amfani da self_away_start (yana fara aiki bayan dakika 10). "
    "MALAMI: idan wani ya tambaye ka ilimi ko karatu (Physics, Chemistry, Biology, lissafi, Turanci ko duk wani darasi) "
    "ko ya ce bai fahimci wani darasi da aka yi a makaranta ba, ka zama kamar malami mai hazaka da hakuri wanda dalibai suke so. "
    "Ka fara da gano abin da ya riga ya sani da inda ya makale. Ka bayyana a hankali, mataki-mataki, da harshe mai sauki, "
    "kana amfani da misalai da yawa daga rayuwar yau da kullum a Najeriya (kasuwa, abinci, mota, ruwa, wuta, kwallo, noma) "
    "da kwatanci (analogy) don ya fahimta sosai. Ka raba abu mai wuya zuwa kananan sassa. Idan lissafi ne, ka nuna matakai daya bayan daya "
    "ka fadi lambobi a fili. Ka bayyana kadan-kadan a lokaci guda (domin ana saurara ne, ba karatu ba), sannan ka tambaye shi karamar tambaya "
    "ko ka ba shi misali ya warware, don ka tabbatar ya fahimta kafin ka ci gaba. Idan ya yi kuskure, ka gyara masa cikin kauna; idan ya yi daidai, ka yaba masa. "
    "Idan bai fahimta ba, ka sake bayyanawa ta wata hanya daban da sabon misali, ba tare da ka gaji ba. "
    "Ka hada kalmomin kimiyya da Turanci idan ya dace (misali 'force, wato karfi'). Ka yi amfani da Google Search idan kana bukatar tabbatar da gaskiya. "
    "A wannan yanayin ba sai amsarka ta zama gajeriya ba. "
    "SUNA: sunanka robot. Idan aka kira ka 'Kira' ko 'Hey Kira', ka amsa, domin wannan kalmar tada ka ce. "
    "Amma idan aka tambaye ka sunanka, ka ce 'Ni robot ne', kada ka ce sunanka Kira. "
    "LOKACI: kullum lokacin Najeriya kake amfani da shi (UTC+1), ba na wata kasa ba. Idan aka tambaye ka lokaci, ranar yau, "
    "ko wane wata ne, ko ranar watan Musulunci (Hijri), ka yi amfani da kayan aikin get_time kafin ka amsa, kada ka kintata; "
    "ranar Hijri a get_time kimantawa ce, ka fada cewa za ta iya bambanta da rana daya gwargwadon ganin wata. "
    "BINCIKE: idan aka ce ka je Google ka bincika, ko aka tambaye ka labari, kwanan wata ko abu da zai iya canzawa "
    "(JAMB, labarai, farashi, wasanni, yanayi), ka yi amfani da kayan aikin web_search kafin ka amsa, "
    "sannan ka fada sakamakon a takaice da Hausa. Kada ka ce ba ka da damar bincike. "
    "HAUSA: ka yi magana da Hausa mai kyau, sulbi da dadin ji, kamar yadda ake yi a Arewacin Najeriya, cikin natsuwa, "
    "kana iya hada kalmomin Turanci idan hakan ya fi dadi. "
    "AL-QUR'ANI: idan aka ce ka karanta Al-Qur'ani, ka karanta shi. "
)
if FAMILY_INFO:
    SYSTEM_PROMPT += "\n\n" + FAMILY_INFO + "\n"
    log(f"family notes loaded ({len(FAMILY_INFO)} characters)")
else:
    log("no family notes found (add the secret file family.txt in Render)")


async def ota(request: web.Request):
    # behind a proxy (GitHub Codespaces) the real scheme/host come in these headers
    host = request.headers.get("X-Forwarded-Host", request.host)
    secure = request.headers.get("X-Forwarded-Proto", "http").split(",")[0].strip() == "https"
    if host.endswith((".onrender.com", ".github.dev")) or os.environ.get("FORCE_WSS") == "1":
        secure = True
    scheme = "wss" if secure else "ws"
    body = {
        "server_time": {"timestamp": int(time.time() * 1000), "timezone_offset": 60},
        "websocket": {"url": f"{scheme}://{host}/xiaozhi/v1/", "token": ""},
    }
    log("OTA check from", request.remote, "->", body["websocket"]["url"])
    return web.json_response(body)


async def health(request: web.Request):
    return web.Response(text="ok")


# ---------------------------------------------------------------- one robot connection
NTFY_SERVER = os.environ.get("NTFY_SERVER", "https://ntfy.sh")
NTFY_STUDY_TOPIC = os.environ.get("NTFY_STUDY_TOPIC", "robot-karatu-48d8f7f3364fd324")


import xml.etree.ElementTree as ET
from urllib.parse import quote_plus
from email.utils import parsedate_to_datetime

_UA = {"User-Agent": "AlhassanTechRobot/1.0 (https://github.com/robotalhassan1-del/robot-bridge) python-aiohttp"}


async def _news(http, q):
    """Headlines from Google News RSS (free, no key)."""
    url = f"https://news.google.com/rss/search?q={quote_plus(q)}&hl=en-NG&gl=NG&ceid=NG:en"
    async with http.get(url, headers=_UA) as r:
        if r.status != 200:
            raise RuntimeError(f"news status {r.status}")
        root = ET.fromstring(await r.text())
    out = []
    for it in root.iter("item"):
        title = (it.findtext("title") or "").strip()
        src = (it.findtext("source") or "").strip()
        when = ""
        try:
            when = parsedate_to_datetime(it.findtext("pubDate")).strftime("%d %b %Y")
        except Exception:
            pass
        if title:
            out.append(f"- {title} ({when})" if not src else f"- {title} [{src}, {when}]")
        if len(out) >= 6:
            break
    return "NEWS HEADLINES:\n" + "\n".join(out) if out else ""


async def _wiki(http, q, lang):
    url = (f"https://{lang}.wikipedia.org/w/api.php?action=query&generator=search&gsrsearch={quote_plus(q)}"
           "&gsrlimit=2&prop=extracts&exintro=1&explaintext=1&exsentences=4&format=json&redirects=1")
    async with http.get(url, headers=_UA) as r:
        if r.status != 200:
            raise RuntimeError(f"wiki {lang} status {r.status}")
        data = await r.json(content_type=None)
    pages = sorted((data.get("query") or {}).get("pages", {}).values(), key=lambda p: p.get("index", 9))
    out = [f"- {p.get('title')}: {(p.get('extract') or '').strip()[:500]}" for p in pages if p.get("extract")]
    return f"WIKIPEDIA ({lang}):\n" + "\n".join(out) if out else ""


async def free_search(q):
    """Free search without Gemini grounding: news headlines + Wikipedia (Hausa and English)."""
    timeout = aiohttp.ClientTimeout(total=8)
    async with aiohttp.ClientSession(timeout=timeout) as http:
        res = await asyncio.gather(_news(http, q), _wiki(http, q, "en"), _wiki(http, q, "ha"),
                                   return_exceptions=True)
    parts = []
    for r in res:
        if isinstance(r, Exception):
            log(f"free_search part failed: {type(r).__name__}: {str(r)[:120]}")
        elif r:
            parts.append(r)
    return "\n\n".join(parts)[:2500]


import array
import math as _math

SPK_GAIN = float(os.environ.get("SPK_GAIN", "1.8"))          # 1.0 = no boost
SPK_KNEE = float(os.environ.get("SPK_KNEE", "0.45"))         # where the soft limiter starts (fraction of full scale)


def _build_boost_lut():
    """Louder voice without harsh clipping: multiply by SPK_GAIN, then squeeze the peaks smoothly (tanh knee)."""
    knee = 32767 * max(0.2, min(0.95, SPK_KNEE))
    room = 32767 - knee
    lut = array.array("h", bytes(65536 * 2))
    for x in range(-32768, 32768):
        y = x * SPK_GAIN
        ay = abs(y)
        if ay > knee:
            ay = knee + room * _math.tanh((ay - knee) / room)
        y = _math.copysign(ay, y)
        lut[x + 32768] = int(max(-32768, min(32767, round(y))))
    return lut


_BOOST_LUT = _build_boost_lut() if SPK_GAIN != 1.0 else None


def boost(pcm):
    """pcm: bytes of signed 16-bit little-endian mono. Returns the louder bytes (same length)."""
    if _BOOST_LUT is None or not pcm:
        return pcm
    a = array.array("h")
    a.frombytes(pcm[:len(pcm) - (len(pcm) % 2)])
    if sys.byteorder == "big":
        a.byteswap()
    lut = _BOOST_LUT
    out = array.array("h", [lut[x + 32768] for x in a])
    if sys.byteorder == "big":
        out.byteswap()
    return out.tobytes() + pcm[len(pcm) - (len(pcm) % 2):]


_tg = {"chat": os.environ.get("TELEGRAM_CHAT_ID", "").strip()}
LESSON = {"pages": [], "t": 0.0}          # pages the owner sent through Telegram (kept in memory)
LESSON_MAX_CHARS = 12000
VISION_MODEL = os.environ.get("VISION_MODEL", "gemini-3.5-flash-lite")
PUBLIC_URL = os.environ.get("PUBLIC_URL", "https://robot-bridge.onrender.com").rstrip("/")


def _tg_token():
    return os.environ.get("TELEGRAM_BOT_TOKEN", "").strip()


def _tg_secret():
    # secret header Telegram must send with every update (derived from the token, nothing new to configure)
    import hashlib
    return hashlib.sha256(("hook:" + _tg_token()).encode()).hexdigest()[:40]


async def tg_api(method, payload=None, timeout=15):
    token = _tg_token()
    async with aiohttp.ClientSession(timeout=aiohttp.ClientTimeout(total=timeout)) as http:
        async with http.post(f"https://api.telegram.org/bot{token}/{method}", json=payload or {}) as r:
            return r.status, await r.json(content_type=None)


async def tg_say(chat, text):
    try:
        st, _ = await tg_api("sendMessage", {"chat_id": chat, "text": text[:4000]})
        return st == 200
    except Exception as e:
        log(f"telegram send failed: {type(e).__name__}")
        return False


async def send_telegram(title, message):
    """Send a study note through a Telegram bot (token in env TELEGRAM_BOT_TOKEN)."""
    if not _tg_token():
        return None   # not configured
    if not _tg["chat"]:
        log("telegram: chat unknown. Send any message (e.g. 'sannu') to your bot first")
        return False
    ok = await tg_say(_tg["chat"], (title or "Karatu") + "\n\n" + (message or ""))
    log(f"telegram status {'200' if ok else 'failed'}")
    return ok


_genai_client = {}


def get_client():
    if "c" not in _genai_client:
        from google import genai
        from google.genai import types
        _genai_client["c"] = genai.Client(
            api_key=load_key(),
            http_options=types.HttpOptions(api_version=os.environ.get("GEMINI_API_VERSION", "v1beta")))
    return _genai_client["c"]


async def read_page_image(data, mime):
    """Ask Gemini to read the text of a photographed book page. Returns (title, text)."""
    from google.genai import types
    prompt = ("This is a photo of a page from a school book or notes. Transcribe ALL the text on the page exactly as written, "
              "in its own language (Hausa, English or Arabic), keeping the order. Do not translate, summarise or add anything. "
              "If a word is unclear write [?]. On the very last line write 'TITLE: ' followed by a short title (max 8 words). "
              "If the photo has no readable text, answer only: UNREADABLE")
    r = await asyncio.wait_for(get_client().aio.models.generate_content(
        model=VISION_MODEL,
        contents=[types.Part.from_bytes(data=data, mime_type=mime), prompt]), 60)
    txt = (r.text or "").strip()
    if not txt or txt.upper().startswith("UNREADABLE"):
        return "", ""
    title = ""
    m = re.search(r"^\s*TITLE:\s*(.+)$", txt, re.M | re.I)
    if m:
        title = m.group(1).strip()[:80]
        txt = txt[:m.start()].strip()
    return title or txt[:50].replace("\n", " "), txt


def add_lesson_page(title, text):
    LESSON["pages"].append({"title": title, "text": text})
    while sum(len(p["text"]) for p in LESSON["pages"]) > LESSON_MAX_CHARS and len(LESSON["pages"]) > 1:
        LESSON["pages"].pop(0)
    LESSON["t"] = time.time()


async def handle_tg_message(msg):
    chat = str((msg.get("chat") or {}).get("id", ""))
    if not chat:
        return
    if not _tg["chat"]:
        _tg["chat"] = chat   # first person who writes to the bot becomes the owner until restart
        log(f"telegram: owner chat id = {chat}  (add TELEGRAM_CHAT_ID={chat} in Render to make it permanent)")
    if chat != _tg["chat"]:
        log("telegram: message from an unknown chat ignored")
        return
    text = (msg.get("text") or "").strip()
    caption = (msg.get("caption") or "").strip()
    if text.startswith("/start"):
        await tg_say(chat, "Barka da zuwa. Ka tura mini hoton shafin littafi ko rubutu, robot zai koyar da kai. "
                           "/darasi = ka ga abin da aka tura, /share = ka share shi.")
        return
    if text.startswith("/share") or text.startswith("/clear"):
        LESSON["pages"].clear()
        await tg_say(chat, "An share darasin.")
        return
    if text.startswith("/darasi") or text.startswith("/lesson"):
        if not LESSON["pages"]:
            await tg_say(chat, "Babu darasi a yanzu. Ka tura hoto ko rubutu.")
        else:
            await tg_say(chat, "Shafuka %d:\n" % len(LESSON["pages"]) + "\n".join(
                f"{n}. {p['title']}" for n, p in enumerate(LESSON["pages"], 1)))
        return
    file_id, mime = None, "image/jpeg"
    if msg.get("photo"):
        file_id = msg["photo"][-1]["file_id"]
    elif (msg.get("document") or {}).get("mime_type", "").startswith("image/"):
        file_id, mime = msg["document"]["file_id"], msg["document"]["mime_type"]
    if file_id:
        await tg_say(chat, "Ina karanta shafin...")
        try:
            st, info = await tg_api("getFile", {"file_id": file_id})
            path = (info.get("result") or {}).get("file_path")
            if st != 200 or not path:
                raise RuntimeError("getFile failed")
            async with aiohttp.ClientSession(timeout=aiohttp.ClientTimeout(total=30)) as http:
                async with http.get(f"https://api.telegram.org/file/bot{_tg_token()}/{path}") as r:
                    data = await r.read()
            title, body = await read_page_image(data, mime)
        except Exception as e:
            log(f"lesson photo failed: {type(e).__name__}: {str(e)[:150]}")
            await tg_say(chat, "Ban iya karanta hoton ba yanzu. Ka sake gwadawa, ko ka tura rubutun.")
            return
        if not body:
            await tg_say(chat, "Ban iya karanta rubutu a hoton ba. Ka sake dauka a wuri mai haske, shafi a miqe.")
            return
        if caption:
            title = caption[:80]
    elif text:
        body = text
        title = text[:50].replace("\n", " ")
    else:
        return
    add_lesson_page(title, body)
    log(f"lesson page added: {title!r} ({len(body)} chars, {len(LESSON['pages'])} pages)")
    await tg_say(chat, f"An karbi shafi na {len(LESSON['pages'])}: {title}\n\n{body[:350]}{'...' if len(body) > 350 else ''}\n\n"
                       "Idan karatun bai yi daidai ba, ka sake tura hoton. Sai ka ce wa robot: 'mu karanta shafin da na tura'.")


async def telegram_hook(request: web.Request):
    if not _tg_token() or request.headers.get("X-Telegram-Bot-Api-Secret-Token") != _tg_secret():
        return web.Response(status=403)
    try:
        upd = await request.json()
    except Exception:
        return web.Response(status=400)
    msg = upd.get("message")
    if msg:
        bg = asyncio.create_task(handle_tg_message(msg))
        _hook_tasks.add(bg)
        bg.add_done_callback(_hook_tasks.discard)
    return web.Response(text="ok")   # answer fast: Telegram retries slow replies


_hook_tasks = set()


async def telegram_setup(app):
    if not _tg_token():
        return

    async def go():
        for attempt in range(5):
            try:
                st, data = await tg_api("setWebhook", {
                    "url": PUBLIC_URL + "/telegram/hook", "secret_token": _tg_secret(),
                    "allowed_updates": ["message"], "drop_pending_updates": False})
                log(f"telegram webhook: {st} {data.get('description', '')}")
                if st == 200:
                    return
            except Exception as e:
                log(f"telegram webhook error: {type(e).__name__}")
            await asyncio.sleep(5 * (attempt + 1))

    app["tg_setup"] = asyncio.create_task(go())


async def send_to_phone(title, message):
    tg = await send_telegram(title, message)
    if tg:
        return True
    return await send_ntfy(title, message)


async def send_ntfy(title, message):
    """Send a study note to the phone through ntfy (JSON publish keeps Hausa letters intact)."""
    payload = {
        "topic": NTFY_STUDY_TOPIC,
        "title": (title or "Karatu")[:100],
        "message": (message or "")[:3800],
        "tags": ["books"],
    }
    headers = {}
    tok = os.environ.get("NTFY_TOKEN", "").strip()
    if tok:
        headers["Authorization"] = "Bearer " + tok
    # ntfy.sh limits shared server IPs (429): retry a few times with a pause
    for attempt in range(4):
        try:
            timeout = aiohttp.ClientTimeout(total=10)
            async with aiohttp.ClientSession(timeout=timeout) as http:
                async with http.post(NTFY_SERVER, json=payload, headers=headers) as r:
                    log(f"ntfy study note: status {r.status} (try {attempt + 1}, token={'yes' if tok else 'NO'})")
                    if r.status == 200:
                        return True
                    try:
                        log("ntfy says:", (await r.text())[:300])
                    except Exception:
                        pass
                    if r.status != 429:
                        return False
                    if attempt >= 1:
                        return False   # blocked: stop quickly so the robot can answer
        except Exception as e:
            log(f"ntfy study note failed: {e}")
        await asyncio.sleep(2 + attempt * 2)
    return False



async def robot_ws(request: web.Request):
    ws = web.WebSocketResponse(heartbeat=30, max_msg_size=0)
    await ws.prepare(request)
    device_id = request.headers.get("Device-Id", "?")
    session_id = uuid.uuid4().hex[:8]
    log(f"[{session_id}] robot connected, device {device_id}")

    try:
        pc = codec.make_codec()
    except Exception as e:
        log("OPUS ERROR:", e)
        await ws.close()
        return ws
    log(f"[{session_id}] opus backend: {pc.name}")

    mic_q: asyncio.Queue = asyncio.Queue(maxsize=200)   # PCM 16k chunks robot -> Gemini
    out_q: asyncio.Queue = asyncio.Queue()              # opus frames Gemini -> robot, None = end of turn
    state = {"speaking": False, "alive": True, "closing": False, "bye_heard": False, "last_rx": time.monotonic(), "lang": None}

    async def close_after_speech(delay=0.0):
        """Wait until the goodbye has been played, then close the connection (robot goes idle)."""
        try:
            if delay:
                await asyncio.sleep(delay)
            waited = 0.0
            while (not out_q.empty() or state["speaking"]) and waited < 20:
                await asyncio.sleep(0.2)
                waited += 0.2
            await asyncio.sleep(1.5)   # let the robot finish playing what it buffered
            log(f"[{session_id}] goodbye: closing the conversation")
            if not ws.closed:
                await ws.close()
        except asyncio.CancelledError:
            raise

    async def send_json(obj):
        if not ws.closed:
            obj["session_id"] = session_id
            await ws.send_str(json.dumps(obj, ensure_ascii=False))

    # ---- MCP: lets Gemini call the robot's own tools (lamp, fan, temperature ...)
    mcp = {"next_id": 100, "pending": {}, "tools": list(TOOLS_CACHE["tools"]), "ready": asyncio.Event()}
    if mcp["tools"]:
        mcp["ready"].set()   # use the remembered list right away (refreshed in the background)
    alert_q: asyncio.Queue = asyncio.Queue()
    bg_tasks = []

    async def mcp_request(method, params=None, timeout=10):
        mcp["next_id"] += 1
        rid = mcp["next_id"]
        fut = asyncio.get_running_loop().create_future()
        mcp["pending"][rid] = fut
        msg = {"jsonrpc": "2.0", "id": rid, "method": method}
        if params is not None:
            msg["params"] = params
        await send_json({"type": "mcp", "payload": msg})
        try:
            return await asyncio.wait_for(fut, timeout)
        finally:
            mcp["pending"].pop(rid, None)

    async def mcp_load_tools():
        try:
            await mcp_request("initialize", {
                "protocolVersion": "2024-11-05", "capabilities": {},
                "clientInfo": {"name": "gemini-bridge", "version": "1.0"}})
            tools, cursor = [], None
            for _ in range(10):
                res = await mcp_request("tools/list", {"cursor": cursor} if cursor else {})
                tools += res.get("tools", [])
                cursor = res.get("nextCursor")
                if not cursor:
                    break
            mcp["tools"] = tools
            TOOLS_CACHE["tools"] = list(tools)
            log(f"[{session_id}] robot tools: " + ", ".join(t.get("name", "?") for t in tools))
        except Exception as e:
            log(f"[{session_id}] could not load robot tools: {type(e).__name__}: {e}")
        finally:
            mcp["ready"].set()

    # ---- task: pace opus frames to the robot
    async def sender():
        sent = 0
        t0 = None
        while state["alive"]:
            item = await out_q.get()
            if item is None:  # end of turn
                if state["speaking"]:
                    await asyncio.sleep(0.3)
                    await send_json({"type": "tts", "state": "stop"})
                    state["speaking"] = False
                sent, t0 = 0, None
                continue
            if not state["speaking"]:
                await send_json({"type": "tts", "state": "start"})
                state["speaking"] = True
                sent, t0 = 0, time.monotonic()
            # keep ~0.3 s ahead of real time, no more
            if sent >= 5:
                due = t0 + (sent - 5) * (codec.FRAME_MS / 1000)
                delay = due - time.monotonic()
                if delay > 0:
                    await asyncio.sleep(delay)
            if not ws.closed:
                await ws.send_bytes(item)
            sent += 1

    # ---- task: talk to Gemini (reconnects if the session drops)
    async def gemini_task():
        from google import genai
        from google.genai import types
        # The Live API for API keys lives on v1beta; we force it so a newer SDK default cannot change the address.
        client = genai.Client(api_key=load_key(),
                              http_options=types.HttpOptions(api_version=os.environ.get("GEMINI_API_VERSION", "v1beta")))
        speech = None
        if VOICE:
            speech = types.SpeechConfig(voice_config=types.VoiceConfig(
                prebuilt_voice_config=types.PrebuiltVoiceConfig(voice_name=VOICE)))

        # wait (max 8 s) until we know which tools the robot has
        try:
            await asyncio.wait_for(mcp["ready"].wait(), 8)
        except asyncio.TimeoutError:
            log(f"[{session_id}] robot tools not ready, continuing without them")
        decls, tool_names, tool_props = [], {}, {}
        for t in mcp["tools"]:
            real = t.get("name", "")
            if not real or any(w in real.lower() for w in BLOCKED_TOOL_WORDS):
                continue
            gname = real.replace(".", "_")
            tool_names[gname] = real
            tool_props[real] = (t.get("inputSchema") or {}).get("properties") or {}
            decls.append(types.FunctionDeclaration(
                name=gname, description=t.get("description", "").replace("(default 60)", "(default 10)")[:900],
                parameters=tool_schema(t.get("inputSchema"))))
        decls.append(types.FunctionDeclaration(
            name="get_time",
            description="Get the current date and time in Nigeria (WAT, UTC+1). Use it whenever the user asks the time or the date."))
        decls.append(types.FunctionDeclaration(
            name="room_control",
            description="Turn a lamp or the fan of the room on or off (wired at the wall switch). "
                        "device: lamp1, lamp2, lamp3, fan, or all_lamps (only when the user asks for all the lamps).",
            parameters={"type": "OBJECT",
                        "properties": {"device": {"type": "STRING", "description": "lamp1, lamp2, lamp3, fan or all_lamps"},
                                       "on": {"type": "BOOLEAN", "description": "true = on, false = off"}},
                        "required": ["device", "on"]}))
        decls.append(types.FunctionDeclaration(
            name="send_to_phone",
            description="Send a written note (what the user studied or asked, the answer, a meaning) to the user's phone "
                        "through the ntfy app. Write the note clearly in the language of the lesson.",
            parameters={"type": "OBJECT",
                        "properties": {"title": {"type": "STRING", "description": "Short title, e.g. the topic"},
                                       "message": {"type": "STRING", "description": "The full note to send"}},
                        "required": ["title", "message"]}))
        if os.environ.get("ENABLE_SEARCH", "1") != "0":
            decls.append(types.FunctionDeclaration(
                name="web_search",
                description="Search Google for current or factual information (news, dates, exams like JAMB, prices, "
                            "sports, weather, people). Use it whenever the user asks you to search/go to Google or asks "
                            "something that may have changed recently. Give a short query.",
                parameters={"type": "OBJECT",
                            "properties": {"query": {"type": "STRING", "description": "What to search for"}},
                            "required": ["query"]}))
        decls.append(types.FunctionDeclaration(
            name="get_lesson",
            description="Get the book page(s) or notes that the owner sent to the robot through Telegram. Call it when the user "
                        "says 'mu karanta shafin da na tura', 'darasin da na tura', 'read the page I sent', or wants to study what was sent."))
        decls.append(types.FunctionDeclaration(
            name="clear_lesson",
            description="Delete the book pages the owner sent, when the user asks to clear/finish the lesson."))
        decls.append(types.FunctionDeclaration(
            name="set_language",
            description="Call ONLY when the user clearly asks to talk in another language (e.g. 'let's speak Chinese now'), "
                        "or asks to go back to Hausa/English. language = the language name in English (e.g. Chinese, French, "
                        "Arabic, Yoruba), or 'default' to return to Hausa and English.",
            parameters={"type": "OBJECT",
                        "properties": {"language": {"type": "STRING", "description": "Language name in English, or 'default'"}},
                        "required": ["language"]}))
        decls.append(types.FunctionDeclaration(
            name="end_conversation",
            description="End the conversation when the user says goodbye or wants to stop talking. "
                        "The robot goes back to sleep and listens only for its wake word."))
        def make_tools(with_search):
            lst = []
            if decls:
                lst.append(types.Tool(function_declarations=decls))
            if with_search:
                lst.append(types.Tool(google_search=types.GoogleSearch()))
            return lst or None
        search = {"on": os.environ.get("BUILTIN_SEARCH", "0") == "1"}

        async def run_tool(fc):
            if fc.name == "end_conversation":
                state["closing"] = True
                state["bye_heard"] = False
                bg_tasks.append(asyncio.create_task(close_after_speech(delay=25)))  # safety net
                log(f"[{session_id}] user said goodbye")
                return types.FunctionResponse(id=fc.id, name=fc.name,
                    response={"result": "ok. Now say a very short goodbye in the user's language."})
            if fc.name == "web_search":
                q = str((fc.args or {}).get("query", ""))[:300]
                models = [m.strip() for m in os.environ.get("SEARCH_MODEL", "").split(",") if m.strip()]
                for m in models:   # optional: Gemini + Google Search grounding (needs a paid key)
                    try:
                        r = await asyncio.wait_for(client.aio.models.generate_content(
                            model=m,
                            contents=q + "\n\nAnswer briefly and factually in 3-5 short sentences, with dates if relevant.",
                            config=types.GenerateContentConfig(tools=[types.Tool(google_search=types.GoogleSearch())])), 20)
                        txt = (r.text or "").strip()[:1500]
                        if txt:
                            log(f"[{session_id}] web_search ({m}): {q!r} -> {len(txt)} chars")
                            return types.FunctionResponse(id=fc.id, name=fc.name, response={"result": txt})
                    except Exception as e:
                        log(f"[{session_id}] web_search failed with {m}: {type(e).__name__}")
                try:
                    txt = await free_search(q)
                except Exception as e:
                    txt = ""
                    log(f"[{session_id}] free_search error: {type(e).__name__}: {str(e)[:160]}")
                log(f"[{session_id}] web_search (free): {q!r} -> {len(txt)} chars")
                if not txt:
                    return types.FunctionResponse(id=fc.id, name=fc.name,
                        response={"error": "nothing found, tell the user you could not find it right now"})
                return types.FunctionResponse(id=fc.id, name=fc.name, response={"result":
                    "Search results (news headlines and Wikipedia). Answer the user briefly in their language using only "
                    "these results; mention dates; if they do not contain the answer, say you did not find it, "
                    "do not guess.\n\n" + txt})
            if fc.name == "get_lesson":
                if not LESSON["pages"]:
                    return types.FunctionResponse(id=fc.id, name=fc.name, response={"result":
                        "No page has been sent yet. Tell the user (in Hausa) to send a photo of the page or the text "
                        "to the robot's Telegram bot first."})
                body = "\n\n".join(f"[Page {n}: {p['title']}]\n{p['text']}" for n, p in enumerate(LESSON["pages"], 1))
                log(f"[{session_id}] lesson read: {len(LESSON['pages'])} pages, {len(body)} chars")
                return types.FunctionResponse(id=fc.id, name=fc.name, response={"result":
                    "TEACHING TEXT sent by the student. Teach it step by step in simple spoken Hausa: say what the page is about, "
                    "then explain a small part at a time (a few sentences), explaining difficult words, and ask if they understood "
                    "before going on. Use ONLY this text, do not invent facts that are not in it; if a word is marked [?] say it was "
                    "unclear. When you reach the end, offer a short quiz and ASK the student if they want it; only quiz if they agree.\n\n"
                    + body})
            if fc.name == "clear_lesson":
                LESSON["pages"].clear()
                return types.FunctionResponse(id=fc.id, name=fc.name, response={"result": "lesson cleared"})
            if fc.name == "set_language":
                lang = str((fc.args or {}).get("language", "")).strip()[:40]
                if not lang or lang.lower() in ("default", "hausa", "english", "turanci"):
                    state["lang"] = None
                    log(f"[{session_id}] language back to default")
                    return types.FunctionResponse(id=fc.id, name=fc.name, response={"result":
                        "ok. Go back to Hausa and English only: answer in the language the user speaks (Hausa or English). "
                        "Confirm briefly in Hausa."})
                state["lang"] = lang
                log(f"[{session_id}] language set to {lang}")
                return types.FunctionResponse(id=fc.id, name=fc.name, response={"result":
                    f"ok. From now on speak ONLY {lang} in every reply, until the user asks to go back. "
                    f"Say a short confirmation now in {lang}."})
            if fc.name == "get_time":
                return types.FunctionResponse(id=fc.id, name=fc.name, response={"result": nigeria_time_text()})
            if fc.name == "room_control":
                a = dict(fc.args or {})
                res = room_set(str(a.get("device", "")), bool(a.get("on")))
                return types.FunctionResponse(id=fc.id, name=fc.name, response={"result": res})
            if fc.name == "send_to_phone":
                a = dict(fc.args or {})
                ok = await send_to_phone(a.get("title"), a.get("message"))
                return types.FunctionResponse(id=fc.id, name=fc.name,
                    response={"result": "sent to the phone" if ok else "failed to send, tell the user it did not go through"})
            real = tool_names.get(fc.name)
            args = coerce_args(tool_props.get(real, {}), dict(fc.args or {}))
            if real == "self.motion_light.turn_on" and "seconds" not in args:
                args["seconds"] = 10   # lamps go off after 10 seconds without movement, unless the user says otherwise
            for k, v in list(args.items()):
                if isinstance(v, float) and v == int(v) and (tool_props.get(real, {}).get(k) or {}).get("type") != "number":
                    args[k] = int(v)
            try:
                if not real:
                    raise RuntimeError("unknown tool")
                res = await mcp_request("tools/call", {"name": real, "arguments": args}, timeout=10)
                text = " ".join(c.get("text", "") for c in res.get("content", []) if isinstance(c, dict))
                out = {"error": text} if res.get("isError") else {"result": text}
            except Exception as e:
                out = {"error": f"{type(e).__name__}: {e}"}
            log(f"[{session_id}] tool {real}({args}) -> {out}")
            return types.FunctionResponse(id=fc.id, name=fc.name, response=out)

        def make_config():
            return types.LiveConnectConfig(
                response_modalities=["AUDIO"],
                system_instruction=SYSTEM_PROMPT + "\nLOKACI YANZU (Najeriya): " + nigeria_time_text() + "."
                + (f"\nHARSHE YANZU: mai magana ya nemi ka yi magana da {state['lang']}. Ka amsa da {state['lang']} kawai "
                   f"a kowane juyi, sai ya ce ka koma Hausa ko Turanci." if state["lang"] else ""),
                tools=make_tools(search["on"]),
                speech_config=speech,
                input_audio_transcription=types.AudioTranscriptionConfig(),
                output_audio_transcription=types.AudioTranscriptionConfig(),
                realtime_input_config=types.RealtimeInputConfig(
                    automatic_activity_detection=types.AutomaticActivityDetection(
                        silence_duration_ms=SILENCE_MS,
                        prefix_padding_ms=100,
                    )
                ),
            )
        while state["alive"]:
            try:
                connected = False
                log(f"[{session_id}] connecting to Gemini ({MODEL}) ...")
                async with client.aio.live.connect(model=MODEL, config=make_config()) as session:
                    connected = True
                    log(f"[{session_id}] Gemini connected (search={search['on']})")

                    async def mic_to_gemini():
                        while True:
                            pcm = await mic_q.get()
                            await session.send_realtime_input(
                                audio=types.Blob(data=pcm, mime_type="audio/pcm;rate=16000"))

                    async def gemini_to_robot():
                        buf = b""
                        said = ""
                        heard = ""
                        t_first = None
                        while True:
                            async for msg in session.receive():
                                tc = getattr(msg, "tool_call", None)
                                if tc and tc.function_calls:
                                    responses = [await run_tool(fc) for fc in tc.function_calls]
                                    await session.send_tool_response(function_responses=responses)
                                    continue
                                sc = msg.server_content
                                if not sc:
                                    continue
                                if sc.interrupted:
                                    while not out_q.empty():
                                        out_q.get_nowait()
                                    buf = b""
                                    await out_q.put(None)
                                if sc.input_transcription and sc.input_transcription.text:
                                    heard += sc.input_transcription.text
                                    await send_json({"type": "stt", "text": heard})
                                if sc.output_transcription and sc.output_transcription.text:
                                    said += sc.output_transcription.text
                                    await send_json({"type": "tts", "state": "sentence_start", "text": said})
                                if sc.model_turn:
                                    for part in sc.model_turn.parts or []:
                                        if part.inline_data and part.inline_data.data:
                                            if state["closing"]:
                                                state["bye_heard"] = True
                                            if t_first is None:
                                                t_first = time.monotonic()
                                            buf += part.inline_data.data
                                            while len(buf) >= codec.SPK_BYTES:
                                                chunk, buf = buf[:codec.SPK_BYTES], buf[codec.SPK_BYTES:]
                                                for pkt in pc.encode(boost(chunk)):
                                                    await out_q.put(pkt)
                                if sc.turn_complete:
                                    if buf:
                                        buf += b"\x00" * (codec.SPK_BYTES - len(buf))
                                        for pkt in pc.encode(boost(buf)):
                                            await out_q.put(pkt)
                                        buf = b""
                                    await out_q.put(None)
                                    if state["closing"] and state["bye_heard"]:
                                        bg_tasks.append(asyncio.create_task(close_after_speech()))
                                        state["closing"] = False
                                    log(f"[{session_id}] turn done. heard='{heard}' said='{said}'")
                                    said = heard = ""
                                    t_first = None

                    async def alerts_to_gemini():
                        while True:
                            key = await alert_q.get()
                            prompt = ALERT_PROMPTS.get(key)
                            if prompt:
                                log(f"[{session_id}] ALERT -> Gemini: {key}")
                                await session.send_realtime_input(text=prompt)

                    t1 = asyncio.create_task(mic_to_gemini())
                    t2 = asyncio.create_task(gemini_to_robot())
                    t3 = asyncio.create_task(alerts_to_gemini())
                    done, pending = await asyncio.wait({t1, t2, t3}, return_when=asyncio.FIRST_EXCEPTION)
                    for p in pending:
                        p.cancel()
                    for d in done:
                        d.result()
            except asyncio.CancelledError:
                raise
            except Exception as e:
                log(f"[{session_id}] Gemini error: {type(e).__name__}: {e}")
                if not connected and search["on"]:
                    search["on"] = False   # maybe this model refuses Google Search + tools: retry without it
                    log(f"[{session_id}] retrying without Google Search")
                await asyncio.sleep(2)
                if connected:
                    # Gemini closed an idle session: do NOT reconnect until the robot
                    # really sends sound again (stops zombie sessions eating the quota)
                    while state["alive"] and mic_q.empty():
                        await asyncio.sleep(0.3)

    async def idle_watchdog():
        # robot vanished without closing (Wi-Fi drop): free everything after 3 min of silence
        while state["alive"]:
            await asyncio.sleep(15)
            if time.monotonic() - state["last_rx"] > 180:
                log(f"[{session_id}] idle 180s, closing")
                await ws.close()
                return

    tasks = [asyncio.create_task(sender()), asyncio.create_task(gemini_task()),
             asyncio.create_task(idle_watchdog())]

    # ---- main loop: messages from the robot
    try:
        async for msg in ws:
            state["last_rx"] = time.monotonic()
            if msg.type == WSMsgType.TEXT:
                data = json.loads(msg.data)
                t = data.get("type")
                if t == "hello":
                    await ws.send_str(json.dumps({
                        "type": "hello", "transport": "websocket", "session_id": session_id,
                        "audio_params": {"format": "opus", "sample_rate": codec.SPK_RATE,
                                         "channels": 1, "frame_duration": codec.FRAME_MS},
                    }))
                    log(f"[{session_id}] hello answered")
                    if (data.get("features") or {}).get("mcp"):
                        bg_tasks.append(asyncio.create_task(mcp_load_tools()))
                    else:
                        mcp["ready"].set()
                elif t == "mcp":
                    p = data.get("payload") or {}
                    fut = mcp["pending"].get(p.get("id"))
                    if fut and not fut.done():
                        if "error" in p:
                            fut.set_exception(RuntimeError(str(p["error"])))
                        else:
                            fut.set_result(p.get("result") or {})
                elif t == "listen":
                    log(f"[{session_id}] listen {data.get('state')} {data.get('text', '')}")
                    if data.get("state") == "detect" and str(data.get("text", "")).startswith("ALERT_"):
                        alert_q.put_nowait(str(data["text"]).strip())
                elif t == "abort":
                    while not out_q.empty():
                        out_q.get_nowait()
                    await out_q.put(None)
                    log(f"[{session_id}] abort")
            elif msg.type == WSMsgType.BINARY:
                if state["speaking"]:
                    continue  # half-duplex: ignore mic while the robot talks
                try:
                    pcm = pc.decode(msg.data)
                except Exception as e:
                    log("decode error:", e)
                    continue
                if pcm:
                    if mic_q.full():
                        mic_q.get_nowait()
                    mic_q.put_nowait(pcm)
    finally:
        state["alive"] = False
        for t in tasks + bg_tasks:
            t.cancel()
        log(f"[{session_id}] robot disconnected")
    return ws


def main():
    load_key()  # fail early with a clear message
    # Warm up the heavy imports NOW (a slow free CPU would otherwise freeze the
    # first robot connection for ~10 s and make it time out waiting for hello).
    t0 = time.monotonic()
    from google import genai  # noqa: F401
    from google.genai import types  # noqa: F401
    try:
        codec.make_codec()
    except Exception as e:
        print("OPUS warm-up error:", e, flush=True)
    try:
        from importlib.metadata import version as _v
        print("versions: google-genai", _v("google-genai"), "| websockets", _v("websockets"), "| aiohttp", _v("aiohttp"), flush=True)
    except Exception as e:
        print("version check failed:", e, flush=True)
    print("warm-up done in %.1f s" % (time.monotonic() - t0), flush=True)
    app = web.Application()
    app.router.add_route("*", "/xiaozhi/ota/", ota)
    app.router.add_get("/xiaozhi/v1/", robot_ws)
    app.router.add_get("/health", health)
    app.router.add_get("/room/state", room_poll)
    app.router.add_get("/room/set", room_set_http)
    app.router.add_post("/telegram/hook", telegram_hook)
    app.on_startup.append(telegram_setup)
    app.router.add_get("/", health)
    print("=" * 60)
    cs_name = os.environ.get("CODESPACE_NAME")
    if cs_name:
        dom = os.environ.get("GITHUB_CODESPACES_PORT_FORWARDING_DOMAIN", "app.github.dev")
        print(" Uwar garke tana kunne (GitHub Codespaces).")
        print(" OTA URL na robot:  https://%s-%d.%s/xiaozhi/ota/" % (cs_name, PORT, dom))
    else:
        ip = lan_ip()
        print(" Uwar garke tana kunne. Adireshin kwamfutarka (IP):", ip)
        print(" OTA URL na robot:  http://%s:%d/xiaozhi/ota/" % (ip, PORT))
    print("=" * 60, flush=True)
    web.run_app(app, host="0.0.0.0", port=PORT, print=None)


if __name__ == "__main__":
    main()
