import aiohttp
import asyncio
import random
import time
import csv
from statistics import mean

# ================= CONFIG (có thể nhập runtime) =================
CONFIG = {
    "base_url": "",                 # sẽ nhập khi chạy
    "method": "GET",               # GET / POST
    "total_requests": 1000,        # tổng request
    "concurrency": 100,            # số request đồng thời tối đa
    "target_rps": 50,              # requests/second mục tiêu
    "ramp_up_seconds": 10,         # tăng tải dần trong X giây
    "timeout": 8,                  # timeout mỗi request (s)
    "retries": 2,                  # số lần retry khi fail
    "backoff_base": 0.3,           # base backoff (s)
    "think_time": (0.05, 0.25),    # delay ngẫu nhiên giữa các request
    "headers": {
        "User-Agent": "LoadTester-Pro/1.0",
        "Accept": "*/*"
    },
    "cookies": {},                 # ví dụ {"session":"abc"}
    "post_json": None,             # ví dụ {"u":"a","p":"b"}
    "post_form": None,             # ví dụ {"q":"hello"}
    "csv_output": "result.csv"
}

# ================ Helper: percentile =================
def percentile(data, p):
    if not data:
        return 0.0
    data = sorted(data)
    k = (len(data)-1) * (p/100)
    f = int(k)
    c = min(f+1, len(data)-1)
    if f == c:
        return data[int(k)]
    d0 = data[f] * (c-k)
    d1 = data[c] * (k-f)
    return d0 + d1

# ================ Rate limiter (token bucket đơn giản) =================
class RateLimiter:
    def __init__(self, rate):
        self.rate = rate
        self.tokens = rate
        self.last = time.time()

    async def acquire(self):
        while True:
            now = time.time()
            elapsed = now - self.last
            self.last = now
            self.tokens += elapsed * self.rate
            if self.tokens > self.rate:
                self.tokens = self.rate
            if self.tokens >= 1:
                self.tokens -= 1
                return
            await asyncio.sleep(max(0.001, 1.0/self.rate))

# ================ Core fetch =================
async def fetch(session, sem, limiter, cfg, stats, latencies, i):
    async with sem:
        await limiter.acquire()

        # think time (giống người thật)
        if cfg["think_time"]:
            await asyncio.sleep(random.uniform(*cfg["think_time"]))

        url = cfg["base_url"]
        method = cfg["method"].upper()

        attempt = 0
        while attempt <= cfg["retries"]:
            start = time.perf_counter()
            try:
                if method == "GET":
                    async with session.get(url, headers=cfg["headers"], cookies=cfg["cookies"], timeout=cfg["timeout"]) as res:
                        await res.read()
                        dur = time.perf_counter() - start
                        latencies.append(dur)
                        if 200 <= res.status < 300:
                            stats["success"] += 1
                        else:
                            stats["fail"] += 1
                        return
                else:
                    async with session.post(
                        url,
                        headers=cfg["headers"],
                        cookies=cfg["cookies"],
                        json=cfg["post_json"],
                        data=cfg["post_form"],
                        timeout=cfg["timeout"]
                    ) as res:
                        await res.read()
                        dur = time.perf_counter() - start
                        latencies.append(dur)
                        if 200 <= res.status < 300:
                            stats["success"] += 1
                        else:
                            stats["fail"] += 1
                        return
            except Exception:
                attempt += 1
                if attempt > cfg["retries"]:
                    stats["fail"] += 1
                    return
                # exponential backoff
                await asyncio.sleep(cfg["backoff_base"] * (2 ** (attempt-1)) + random.uniform(0, 0.1))

# ================ Runner =================
async def run(cfg):
    connector = aiohttp.TCPConnector(limit=cfg["concurrency"], ttl_dns_cache=300, ssl=False, enable_cleanup_closed=True)
    timeout = aiohttp.ClientTimeout(total=None, sock_connect=cfg["timeout"], sock_read=cfg["timeout"])

    sem = asyncio.Semaphore(cfg["concurrency"])
    limiter = RateLimiter(cfg["target_rps"])

    stats = {"success": 0, "fail": 0}
    latencies = []

    start_time = time.time()

    async with aiohttp.ClientSession(connector=connector, timeout=timeout) as session:
        tasks = []

        # ramp-up: tăng dần RPS/concurrency theo thời gian
        ramp_steps = max(1, cfg["ramp_up_seconds"])
        per_step = max(1, cfg["total_requests"] // ramp_steps)

        req_id = 0
        for step in range(ramp_steps):
            # tăng nhẹ RPS theo step
            limiter.rate = max(1, int(cfg["target_rps"] * (step+1) / ramp_steps))
            for _ in range(per_step):
                tasks.append(fetch(session, sem, limiter, cfg, stats, latencies, req_id))
                req_id += 1
            await asyncio.sleep(1)

        # phần còn lại
        while req_id < cfg["total_requests"]:
            tasks.append(fetch(session, sem, limiter, cfg, stats, latencies, req_id))
            req_id += 1

        await asyncio.gather(*tasks)

    total_time = time.time() - start_time

    # ===== METRICS =====
    avg = mean(latencies) if latencies else 0
    p50 = percentile(latencies, 50)
    p95 = percentile(latencies, 95)
    p99 = percentile(latencies, 99)
    throughput = (stats["success"] + stats["fail"]) / total_time if total_time > 0 else 0

    print("\n===== RESULT =====")
    print(f"URL: {cfg['base_url']}")
    print(f"Method: {cfg['method']}")
    print(f"Total: {cfg['total_requests']}")
    print(f"Success: {stats['success']}")
    print(f"Fail: {stats['fail']}")
    print(f"Avg: {avg:.3f}s | p50: {p50:.3f}s | p95: {p95:.3f}s | p99: {p99:.3f}s")
    print(f"Throughput: {throughput:.2f} req/s")
    print(f"Total time: {total_time:.2f}s")

    # ===== CSV =====
    with open(cfg["csv_output"], "w", newline="") as f:
        writer = csv.writer(f)
        writer.writerow(["latency_seconds"])
        for x in latencies:
            writer.writerow([round(x, 6)])

    print(f"Saved CSV -> {cfg['csv_output']}")

# ================ CLI =================
def main():
    print("🔥 LOAD TESTER PRO (LEGAL) 🔥")

    CONFIG["base_url"] = input("👉 URL: ").strip()
    CONFIG["method"] = input("👉 Method (GET/POST) [GET]: ").strip().upper() or "GET"
    CONFIG["total_requests"] = int(input("👉 Total requests [1000]: ") or "1000")
    CONFIG["concurrency"] = int(input("👉 Concurrency [100]: ") or "100")
    CONFIG["target_rps"] = int(input("👉 Target RPS [50]: ") or "50")
    CONFIG["ramp_up_seconds"] = int(input("👉 Ramp-up seconds [10]: ") or "10")

    if CONFIG["method"] == "POST":
        use_json = input("👉 POST JSON? (y/n): ").lower() == "y"
        if use_json:
            CONFIG["post_json"] = {"sample": "data"}
            CONFIG["post_form"] = None
        else:
            CONFIG["post_form"] = {"sample": "data"}
            CONFIG["post_json"] = None

    asyncio.run(run(CONFIG))

if __name__ == "__main__":
    main()