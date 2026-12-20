"""
Discord username checker -> webhook alerts.
- 10 proxies, per-proxy rate-limit state
- Parses retry_after from BOTH headers and JSON body on 429
- Tests actual POST endpoint at startup
- 4-letter and 5-letter pronounceable candidates
"""

import itertools
import json
import os
import random
import threading
import time

import requests

# ---------- CONFIG ----------
# Webhook and proxies live in secrets.json (git-ignored; see secrets.example.json).
with open(os.path.join(os.path.dirname(os.path.abspath(__file__)), "secrets.json"), encoding="utf-8") as _f:
    _secrets = json.load(_f)

WEBHOOK_URL = _secrets["webhook_url"]
PING_USER_ID = "976077156402753586"
THREADS = 8
START_INTERVAL = 0.7
MIN_INTERVAL = 0.3
MAX_INTERVAL = 30
MAX_PROXY_FAILS = 5
MAX_RETRIES_PER_NAME = 5
DEBUG = True
WORDLIST = "words.txt"
CHECKED_FILE = "checked.json"

PROXIES = _secrets["proxies"]

CHECK_URL = "https://discord.com/api/v9/unique-username/username-attempt-unauthed"

HEADERS = {
    "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
                  "(KHTML, like Gecko) Chrome/120.0.0.0 Safari/537.36",
    "Accept": "*/*",
    "Accept-Language": "en-US,en;q=0.9",
    "Content-Type": "application/json",
    "Origin": "https://discord.com",
    "Referer": "https://discord.com/",
    "X-Discord-Locale": "en-US",
}
# -----------------------------

lock = threading.Lock()
checked = set()
stats = {"done": 0, "found": 0}
debug_printed = {"count": 0}
DEBUG_LIMIT = 5


def normalize_proxy(raw):
    raw = raw.strip()
    if "://" in raw:
        return raw
    parts = raw.split(":")
    if len(parts) == 4:
        ip, port, user, pw = parts
        return f"http://{user}:{pw}@{ip}:{port}"
    if len(parts) == 2:
        return "http://" + raw
    return None


class ProxyState:
    def __init__(self, proxy_url):
        self.url = proxy_url
        self.session = requests.Session()
        self.session.headers.update(HEADERS)
        if proxy_url:
            self.session.proxies.update({"http": proxy_url, "https": proxy_url})
        self.interval = START_INTERVAL
        self.next_slot = 0.0
        self.good_streak = 0
        self.fails = 0
        self.dead = False
        self.lock = threading.Lock()

    def wait_for_slot(self):
        with self.lock:
            now = time.time()
            slot = max(now, self.next_slot)
            self.next_slot = slot + self.interval
            delay = slot - now
        if delay > 5:
            print(f"[rate-limit] {self.url or 'DIRECT'} waiting {delay:.0f}s")
        if delay > 0:
            time.sleep(delay)

    def set_cooldown(self, seconds):
        with self.lock:
            wait = float(seconds)
            self.next_slot = max(self.next_slot, time.time() + wait + 0.5)
            self.interval = min(MAX_INTERVAL, max(self.interval, MIN_INTERVAL) * 1.5)
            self.good_streak = 0

    def update_from_headers(self, headers):
        remaining = headers.get("X-RateLimit-Remaining")
        reset_after = headers.get("X-RateLimit-Reset-After")
        retry_after = headers.get("Retry-After")

        with self.lock:
            if retry_after:
                try:
                    wait = float(retry_after)
                except ValueError:
                    wait = 30.0
                self.next_slot = max(self.next_slot, time.time() + wait + 0.5)
                self.interval = min(MAX_INTERVAL, self.interval * 1.5)
                self.good_streak = 0
                return
            if remaining is not None:
                try:
                    rem = int(remaining)
                except ValueError:
                    rem = -1
                if rem <= 0:
                    wait = 1.0
                    if reset_after:
                        try:
                            wait = float(reset_after)
                        except ValueError:
                            pass
                    self.next_slot = max(self.next_slot, time.time() + wait + 0.5)
                    self.good_streak = 0
                    return
                if rem == 1:
                    self.interval = min(MAX_INTERVAL, self.interval * 1.2)
                    self.good_streak = 0
                    return
            self.good_streak += 1
            if self.good_streak >= 20:
                self.interval = max(MIN_INTERVAL, self.interval * 0.9)
                self.good_streak = 0

    def mark_fail(self):
        with self.lock:
            self.fails += 1
            if self.fails >= MAX_PROXY_FAILS and not self.dead:
                self.dead = True
                print(f"[proxy dead] {self.url or 'DIRECT'}")

    def mark_ok(self):
        with self.lock:
            self.fails = 0


class ProxyPool:
    def __init__(self, proxy_urls):
        self.states = [ProxyState(u) for u in proxy_urls]
        self.direct = ProxyState(None)
        self.index = 0
        self.lock = threading.Lock()

    def next_healthy(self):
        with self.lock:
            n = len(self.states)
            if n == 0:
                return self.direct
            for _ in range(n):
                state = self.states[self.index % n]
                self.index += 1
                if not state.dead:
                    return state
            return self.direct

    def alive_count(self):
        return sum(1 for s in self.states if not s.dead)


def load_proxies():
    urls = []
    for raw in PROXIES:
        url = normalize_proxy(raw)
        if url:
            urls.append(url)
        else:
            print(f"[warn] couldn't parse proxy: {raw}")
    print(f"[proxies] loaded {len(urls)}")
    return urls


def extract_retry_after(r):
    """Try headers first, then JSON body."""
    ra = r.headers.get("Retry-After")
    if ra is not None:
        try:
            return float(ra)
        except ValueError:
            pass
    try:
        body = r.json()
        if "retry_after" in body:
            return float(body["retry_after"])
    except Exception:
        pass
    return 30.0


def test_proxies(pool):
    print("[test] probing proxies against POST endpoint...")
    for state in pool.states:
        try:
            r = state.session.post(
                CHECK_URL,
                json={"username": f"zztest{random.randint(100000, 999999)}"},
                timeout=15,
            )
            if r.status_code == 200:
                print(f"  OK   {state.url} -> 200")
            elif r.status_code == 429:
                ra = extract_retry_after(r)
                state.set_cooldown(ra)
                print(f"  LIMIT {state.url} -> 429 retry_after={ra:.0f}s")
            else:
                print(f"  BAD  {state.url} -> status {r.status_code}")
                if r.status_code in (403, 407):
                    state.dead = True
        except Exception as e:
            print(f"  DEAD {state.url} -> {type(e).__name__}: {e}")
            state.dead = True

    usable = sum(1 for s in pool.states if not s.dead)
    now = time.time()
    ready = sum(1 for s in pool.states if not s.dead and s.next_slot <= now)
    print(f"[test] {usable}/{len(pool.states)} reachable, {ready} ready now")


def load_checked():
    if os.path.exists(CHECKED_FILE):
        with open(CHECKED_FILE) as f:
            return set(json.load(f))
    return set()


def save_checked():
    with lock:
        data = sorted(checked)
    with open(CHECKED_FILE, "w") as f:
        json.dump(data, f)


def build_candidates():
    names = []
    if os.path.exists(WORDLIST):
        with open(WORDLIST) as f:
            names += [l.strip().lower() for l in f if l.strip()]

    v = "aeiou"
    c = "bcdfghjklmnprstvwyz"
    patterns_4 = ["cvcv", "cvvc", "cvcc", "ccvc", "vcvc"]
    patterns_5 = ["cvcvc", "cvccv", "ccvcv", "cvcvv", "vcvcv"]

    pool = set()
    for p in patterns_4 + patterns_5:
        sets = [v if ch == "v" else c for ch in p]
        for combo in itertools.product(*sets):
            pool.add("".join(combo))

    rest = list(pool)
    random.shuffle(rest)
    names += rest

    seen = set()
    for n in names:
        if n not in checked and n not in seen:
            seen.add(n)
            yield n


def _debug(label, msg):
    if not DEBUG:
        return
    with lock:
        if debug_printed["count"] >= DEBUG_LIMIT:
            return
        debug_printed["count"] += 1
    print(f"[debug:{label}] {msg}")


def check(name, pool):
    """True=taken, False=available, None=retry."""
    state = pool.next_healthy()
    state.wait_for_slot()

    try:
        r = state.session.post(CHECK_URL, json={"username": name}, timeout=15)
    except requests.RequestException as e:
        state.mark_fail()
        _debug("exc", f"{name}: {type(e).__name__}: {e}")
        return None

    state.mark_ok()
    state.update_from_headers(r.headers)

    if r.status_code == 429:
        ra = extract_retry_after(r)
        state.set_cooldown(ra)
        _debug("429", f"{name}: retry_after={ra:.0f}s via {state.url}")
        return None
    if r.status_code == 403:
        state.mark_fail()
        _debug("403", f"{name}: {r.text[:200]!r}")
        return None
    if r.status_code != 200:
        _debug("http", f"{name}: status={r.status_code} body={r.text[:200]!r}")
        time.sleep(2)
        return None

    try:
        data = r.json()
    except ValueError:
        _debug("json", f"{name}: body={r.text[:200]!r}")
        return None

    if "taken" in data:
        return bool(data["taken"])
    if "available" in data:
        return not data["available"]

    _debug("fmt", f"{name}: unexpected body={data!r}")
    return None


def alert(name):
    payload = {
        "content": f"<@{PING_USER_ID}>",
        "embeds": [{
            "title": "Username available!",
            "description": f"**{name}** is available right now.",
            "color": 0x57F287,
        }],
        "allowed_mentions": {"users": [PING_USER_ID]},
    }
    try:
        requests.post(WEBHOOK_URL, json=payload, timeout=15)
    except requests.RequestException:
        pass


def worker(names_iter, iter_lock, pool, idx):
    while True:
        with iter_lock:
            name = next(names_iter, None)
        if name is None:
            return

        taken = None
        tries = 0
        while taken is None and tries < MAX_RETRIES_PER_NAME:
            try:
                taken = check(name, pool)
            except Exception as e:
                print(f"[worker {idx}] uncaught: {type(e).__name__}: {e}")
                taken = None
            tries += 1

        if taken is None:
            print(f"[skip] {name}: gave up after {tries} tries")
            continue

        with lock:
            checked.add(name)
            stats["done"] += 1
            done = stats["done"]

        if taken:
            print(f"{name}: taken")
        else:
            with lock:
                stats["found"] += 1
            print(f"{name}: AVAILABLE")
            alert(name)

        if done % 50 == 0:
            save_checked()
            print(f"-- {done} checked, {stats['found']} found, "
                  f"proxies alive: {pool.alive_count()}/{len(pool.states)}")


def main():
    checked.update(load_checked())
    pool = ProxyPool(load_proxies())
    test_proxies(pool)

    if not os.path.exists(WORDLIST):
        print(f"[info] {WORDLIST} not found — using generated patterns only")
    print(f"[info] already checked: {len(checked)}")

    names_iter = build_candidates()
    iter_lock = threading.Lock()
    threads = [threading.Thread(target=worker, args=(names_iter, iter_lock, pool, i),
                                daemon=True)
               for i in range(THREADS)]
    for t in threads:
        t.start()
    try:
        while any(t.is_alive() for t in threads):
            time.sleep(1)
    except KeyboardInterrupt:
        print("Stopping...")
    save_checked()
    print(f"[done] checked={stats['done']} found={stats['found']}")


if __name__ == "__main__":
    main()