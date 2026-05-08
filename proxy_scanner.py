import requests
import csv
import threading
import queue
import time
import socket
from urllib.parse import urlparse, parse_qs, unquote

PROXY_SOURCES = [
        "https://raw.githubusercontent.com/SoliSpirit/mtproto/master/all_proxies.txt",
        "https://raw.githubusercontent.com/V2RayRoot/V2RayConfig/refs/heads/main/Config/proxies.txt",
        "https://raw.githubusercontent.com/sakha1370/V2rayCollector/refs/heads/main/active_mtproto_proxies.txt",
        "https://raw.githubusercontent.com/WhitePrime/xraycheck/refs/heads/main/configs/white-list_mtproto",
        "https://raw.githubusercontent.com/Surfboardv2ray/TGProto/refs/heads/main/proxies-tested.txt",
        "https://raw.githubusercontent.com/kort0881/telegram-proxy-collector/refs/heads/main/proxy_list.txt",
        "https://raw.githubusercontent.com/devho3ein/tg-proxy/refs/heads/main/proxys/All_Proxys.txt",
        "https://raw.githubusercontent.com/Grim1313/mtproto-for-telegram/refs/heads/master/all_proxies.txt"
]

OUTPUT_FILE = "working_proxies.csv"
CACHE_FILE = "proxies_cache.txt"
WORKERS = 30
TIMEOUT = 8

results = []
results_lock = threading.Lock()
stats = {"checked": 0, "working": 0, "failed": 0}
stats_lock = threading.Lock()

def parse_proxy_line(line):
    line = line.strip()
    if not line or line.startswith("#"):
        return None
    
    try:
        if "t.me/proxy?" in line:
            parsed = urlparse(line)
            params = parse_qs(parsed.query)
            if "server" in params and "port" in params and "secret" in params:
                return {
                    "server": params["server"][0],
                    "port": int(params["port"][0]),
                    "secret": params["secret"][0],
                    "url": line
                }
        elif "://" in line:
            parsed = urlparse(line)
            secret = parsed.password or ""
            if secret:
                return {
                    "server": parsed.hostname,
                    "port": parsed.port or 443,
                    "secret": secret,
                    "url": line
                }
        else:
            parts = line.split(":")
            if len(parts) >= 3:
                return {
                    "server": parts[0],
                    "port": int(parts[1]),
                    "secret": parts[2].strip(),
                    "url": line
                }
    except:
        pass
    return None

def save_cache(data):
    with open(CACHE_FILE, "w", encoding="utf-8") as f:
        f.write(data)
    print(f"[*] Cache saved to {CACHE_FILE}")

def load_cache():
    try:
        with open(CACHE_FILE, "r", encoding="utf-8") as f:
            data = f.read()
        print(f"[*] Loaded cache from {CACHE_FILE}")
        return data
    except:
        return None

def fetch_proxies():
    proxies = []
    all_raw = []
    
    for url in PROXY_SOURCES:
        try:
            resp = requests.get(url, timeout=15)
            all_raw.append(resp.text)
            count = 0
            for line in resp.text.split("\n"):
                proxy = parse_proxy_line(line)
                if proxy and not proxy["secret"].startswith("dd"):
                    proxies.append(proxy)
                    count += 1
            print(f"[+] Loaded from {url}: {count} proxies")
        except Exception as e:
            print(f"[-] Failed to fetch {url}: {e}")
    
    if all_raw:
        save_cache("\n---SEPARATOR---\n".join(all_raw))
    elif not proxies:
        print("[*] Trying to load from cache...")
        cached = load_cache()
        if cached:
            for part in cached.split("\n---SEPARATOR---\n"):
                for line in part.split("\n"):
                    proxy = parse_proxy_line(line)
                    if proxy and not proxy["secret"].startswith("dd"):
                        proxies.append(proxy)
            print(f"[*] Loaded from cache: {len(proxies)} proxies")
    
    return proxies

def check_proxy(proxy):
    server = proxy["server"]
    port = proxy["port"]
    
    start = time.time()
    try:
        sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        sock.settimeout(TIMEOUT)
        sock.connect((server, port))
        sock.close()
        elapsed = round(time.time() - start, 2)
        return True, elapsed
    except Exception as e:
        return False, 0

def worker(q):
    while True:
        try:
            proxy = q.get(timeout=1)
        except:
            break
        
        is_working, elapsed = check_proxy(proxy)
        
        with stats_lock:
            stats["checked"] += 1
            if is_working:
                stats["working"] += 1
            else:
                stats["failed"] += 1
        
        if is_working:
            result = {
                "server": proxy["server"],
                "port": proxy["port"],
                "secret": proxy["secret"],
                "response_time": elapsed,
                "checked_at": time.strftime("%Y-%m-%d %H:%M:%S")
            }
            with results_lock:
                results.append(result)
            
            tg_link = f"https://t.me/proxy?server={proxy['server']}&port={proxy['port']}&secret={proxy['secret']}"
            print(f"[WORKING] {proxy['server']}:{proxy['port']} | Time: {elapsed}s | {tg_link}")
        
        q.task_done()

def save_csv():
    if not results:
        print("\n[!] No working proxies found")
        return
    
    with open(OUTPUT_FILE, "w", newline="", encoding="utf-8") as f:
        writer = csv.DictWriter(f, fieldnames=["server", "port", "secret", "response_time", "checked_at"])
        writer.writeheader()
        writer.writerows(results)
    print(f"\n[+] Saved {len(results)} working proxies to {OUTPUT_FILE}")

def main():
    print("[*] Fetching proxy lists...")
    proxies = fetch_proxies()
    print(f"[*] Total proxies to check: {len(proxies)}")
    
    q = queue.Queue()
    for p in proxies:
        q.put(p)
    
    print(f"[*] Starting {WORKERS} workers...\n")
    
    threads = []
    for _ in range(WORKERS):
        t = threading.Thread(target=worker, args=(q,))
        t.start()
        threads.append(t)
    
    q.join()
    
    for t in threads:
        t.join()
    
    print(f"\n[*] Done! Checked: {stats['checked']}, Working: {stats['working']}, Failed: {stats['failed']}")
    save_csv()

if __name__ == "__main__":
    main()