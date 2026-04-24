import asyncio
import time
from collections import deque

import aiohttp


urls_raw = (
    'google.ru yandex.com rt.com mail.ru vk.com github.com gitlab.com w3schools.com '
    'microsoft.com firefox.com python.org java.com'
)
N_WORKERS = 5
FETCHES_PER_SEC = 10


async def fetch_url(url, n_retries: int, tout: float, factor: float):
    for i in range(n_retries):
        try:
            timeout = aiohttp.ClientTimeout(total=tout, sock_connect=tout, sock_read=tout)
            async with aiohttp.ClientSession(timeout=timeout) as session:
                async with session.get(url) as response:
                    return await response.text()
        except asyncio.TimeoutError:
            if i == n_retries - 1:
                print(f'timeout error for url {url}')
                break
            tout *= factor
    return None


async def fetch_worker(worker_n: int, fetch_times: deque, queue: asyncio.Queue, n_retries=3, tout=1., factor=2):
    while True:
        url = await queue.get()
        if url is None:
            break
        while len(fetch_times) == FETCHES_PER_SEC and fetch_times[0] > time.perf_counter() - 1:
            print('wait for fetch to complete')
            await asyncio.sleep(fetch_times[0] + 1 - time.perf_counter())
        fetch_times.append(time.perf_counter())
        data = await fetch_url(url, n_retries, tout, factor)
        if data:
            print(f'recvd data len {len(data)} for url {url} worker{worker_n}')


async def main():
    queue = asyncio.Queue()
    fetch_times = deque(maxlen=FETCHES_PER_SEC)
    urls = ['http://' + url for url in urls_raw.split()]
    for url in urls * 2 + [None] * N_WORKERS:
        await queue.put(url)
    await asyncio.gather(*[fetch_worker(1+i, fetch_times, queue) for i in range(N_WORKERS)])


asyncio.run(main())
