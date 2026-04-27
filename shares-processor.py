import asyncio
import random
import time
from collections import deque


TICKERS = ['AAPL', 'GOOGL', 'MSFT']
AVERAGE_N = 5
EVAL_T = 1


async def price_stream():
    # Имитация потока данных (уже дана)
    while True:
        ticker = random.choice(TICKERS)
        price = random.uniform(100, 103)
        yield {'ticker': ticker, 'price': price, 'timestamp': time.time()}
        await asyncio.sleep(random.uniform(0.1, 0.5))


class TickerData:
    av = 0
    triggered = False
    q_av = deque(maxlen=AVERAGE_N)
    q_desc = deque()
    q_asc = deque()


'''
Условие: Есть генератор, который выдаёт сообщения (цены акций). Нужно:
    Группировать сообщения по тикеру (AAPL, GOOGL, MSFT)
    Вычислять скользящее среднее за последние 5 значений
    Если цена меняется более чем на 2% за секунду — отправлять alert
'''
async def price_processor():
    tickers_dict = {ticker: TickerData() for ticker in TICKERS}
    async for share_dict in price_stream():
        ticker = share_dict.pop('ticker')
        price, timestamp = (share_dict[k] for k in 'price timestamp'.split())
        ticker_data = tickers_dict[ticker]
        val_out = 0
        if AVERAGE_N == len(ticker_data.q_av):
            val_out = ticker_data.q_av[0]
        ticker_data.q_av.append(price)
        if len(ticker_data.q_av) < AVERAGE_N:
            ticker_data.av = (
                (ticker_data.av * (len(ticker_data.q_av) - 1) + ticker_data.q_av[-1])
                / len(ticker_data.q_av)
            )
        else:
            ticker_data.av += (ticker_data.q_av[-1] - val_out) / AVERAGE_N
        print(f'average {ticker_data.av} for ticker {ticker}')

        while ticker_data.q_desc and ticker_data.q_desc[0]['timestamp'] + EVAL_T < timestamp:
            ticker_data.q_desc.popleft()
        while ticker_data.q_desc and ticker_data.q_desc[-1]['price'] < price:
            ticker_data.q_desc.pop()
        ticker_data.q_desc.append(share_dict.copy())

        while ticker_data.q_asc and ticker_data.q_asc[0]['timestamp'] + EVAL_T < timestamp:
            ticker_data.q_asc.popleft()
        while ticker_data.q_asc and ticker_data.q_asc[-1]['price'] > price:
            ticker_data.q_asc.pop()
        ticker_data.q_asc.append(share_dict.copy())

        min_price = ticker_data.q_asc[0]['price']
        max_price = ticker_data.q_desc[0]['price']
        triggered = max_price > min_price * 1.02
        if triggered and not ticker_data.triggered:
            print(f'price jump from {min_price} to {max_price} alert for {ticker}')
        ticker_data.triggered = triggered


async def main():
    await price_processor()


asyncio.run(main())

