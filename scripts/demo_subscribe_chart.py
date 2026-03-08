#!/usr/bin/env python3
"""
alpha-market-service WebSocket client demo — set_chart (kline / tick)

Subscribes to kline or tick data via the set_chart protocol, displays
initial snapshot and real-time updates using the tqsdk diff protocol.

Usage:
    # 1-minute kline, 200 bars
    python demo_subscribe_chart.py --symbol SHFE.rb2610 --duration 60

    # 10-second kline
    python demo_subscribe_chart.py --symbol SHFE.rb2610 --duration 10

    # tick data
    python demo_subscribe_chart.py --symbol SHFE.rb2610 --duration 0

    # 15-minute kline, 50 bars
    python demo_subscribe_chart.py --symbol SHFE.rb2610 --duration 900 --width 50

Requires:
    pip install websockets>=8.1
"""

import argparse
import asyncio
import json
import sys
import uuid
from datetime import datetime

try:
    import websockets
except ImportError:
    print("需要安装 websockets:")
    print("  pip install 'websockets>=8.1'")
    sys.exit(1)


DURATION_LABELS = {
    0: "Tick",
    1: "1s K线",
    5: "5s K线",
    10: "10s K线",
    30: "30s K线",
    60: "1min K线",
    300: "5min K线",
    900: "15min K线",
    1800: "30min K线",
    3600: "1h K线",
    86400: "日K线",
}


def ns_to_str(ns: int) -> str:
    """Convert nanosecond timestamp to readable string."""
    if not isinstance(ns, (int, float)) or ns <= 0:
        return str(ns)
    return datetime.fromtimestamp(ns / 1e9).strftime("%Y-%m-%d %H:%M:%S")


def fmt_duration(seconds: int) -> str:
    if seconds in DURATION_LABELS:
        return DURATION_LABELS[seconds]
    if seconds < 60:
        return f"{seconds}s K线"
    if seconds < 3600:
        return f"{seconds // 60}min K线"
    return f"{seconds // 3600}h K线"


class ChartClient:
    def __init__(self, host: str, port: int, symbol: str,
                 duration_sec: int, view_width: int):
        self.url = f"ws://{host}:{port}/ws"
        self.symbol = symbol
        self.duration_sec = duration_sec
        self.duration_ns = duration_sec * 1_000_000_000
        self.view_width = view_width
        self.chart_id = f"demo_{uuid.uuid4().hex[:8]}"

        self.is_tick = duration_sec == 0
        self.serial_key = "ticks" if self.is_tick else "klines"
        self.duration_key = str(self.duration_ns)

        self.data: dict[int, dict] = {}
        self.chart_state: dict = {}
        self.serial_meta: dict = {}
        self.msg_count = 0
        self.update_count = 0

    async def run(self):
        label = fmt_duration(self.duration_sec)
        print(f"正在连接 {self.url} ...")
        print(f"合约: {self.symbol}  周期: {label}  "
              f"view_width: {self.view_width}  chart_id: {self.chart_id}")
        print("按 Ctrl+C 退出\n")

        try:
            async with websockets.connect(
                self.url, ping_interval=30, ping_timeout=10, max_size=None
            ) as ws:
                print(f"[{self._ts()}] 已连接")

                request = {
                    "aid": "set_chart",
                    "chart_id": self.chart_id,
                    "ins_list": self.symbol,
                    "duration": self.duration_ns,
                    "view_width": self.view_width,
                }
                await ws.send(json.dumps(request))
                print(f"[{self._ts()}] set_chart 请求已发送")

                async for message in ws:
                    self._handle_message(message)

        except websockets.ConnectionClosed as e:
            print(f"[{self._ts()}] 连接关闭: code={e.code} reason={e.reason}")
        except OSError as e:
            print(f"[{self._ts()}] 连接失败: {e}")

    def _handle_message(self, message: str):
        self.msg_count += 1
        try:
            pack = json.loads(message)
        except json.JSONDecodeError:
            return

        aid = pack.get("aid")
        if aid == "rsp_login":
            print(f"[{self._ts()}] 登录响应: session={pack.get('session_id')}")
            return
        if aid != "rtn_data":
            return

        data_list = pack.get("data", [])
        if not isinstance(data_list, list):
            return

        new_bars = {}
        chart_updated = False
        meta_updated = False

        for d in data_list:
            if not isinstance(d, dict):
                continue

            charts = d.get("charts")
            if isinstance(charts, dict):
                c = charts.get(self.chart_id)
                if isinstance(c, dict):
                    self.chart_state.update(c)
                    chart_updated = True

            serial_domain = d.get(self.serial_key)
            if isinstance(serial_domain, dict):
                by_sym = serial_domain.get(self.symbol)
                if isinstance(by_sym, dict):
                    if self.is_tick:
                        serial_obj = by_sym
                    else:
                        serial_obj = by_sym.get(self.duration_key)
                        if not isinstance(serial_obj, dict):
                            serial_obj = None

                    if isinstance(serial_obj, dict):
                        bar_data = serial_obj.get("data")
                        if isinstance(bar_data, dict):
                            for id_str, bar in bar_data.items():
                                if isinstance(bar, dict):
                                    bar_id = int(id_str)
                                    if bar_id not in self.data:
                                        self.data[bar_id] = {}
                                    self.data[bar_id].update(bar)
                                    new_bars[bar_id] = self.data[bar_id]

                        for mk in ("last_id", "market_time_length",
                                    "trading_day_start_id", "trading_day_end_id",
                                    "trading_day_length"):
                            if mk in serial_obj:
                                self.serial_meta[mk] = serial_obj[mk]
                                meta_updated = True

        if chart_updated and self.chart_state.get("ready"):
            left = self.chart_state.get("left_id", "?")
            right = self.chart_state.get("right_id", "?")
            more = self.chart_state.get("more_data", "?")
            last = self.serial_meta.get("last_id", "?")
            print(f"[{self._ts()}] chart ready  "
                  f"left_id={left}  right_id={right}  "
                  f"last_id={last}  more_data={more}")

        if new_bars:
            self.update_count += 1
            if self.is_tick:
                self._print_ticks(new_bars)
            else:
                self._print_klines(new_bars)

    def _print_klines(self, bars: dict[int, dict]):
        for bar_id in sorted(bars.keys()):
            b = bars[bar_id]
            dt = ns_to_str(b.get("datetime", 0))
            o = b.get("open", "")
            h = b.get("high", "")
            lo = b.get("low", "")
            c = b.get("close", "")
            vol = b.get("volume", "")
            oi = b.get("close_oi", "")
            print(
                f"[{self._ts()}] K#{bar_id}  {dt}  "
                f"O={o}  H={h}  L={lo}  C={c}  "
                f"V={vol}  OI={oi}"
            )

    def _print_ticks(self, bars: dict[int, dict]):
        for bar_id in sorted(bars.keys()):
            t = bars[bar_id]
            dt = ns_to_str(t.get("datetime", 0))
            last = t.get("last_price", "")
            vol = t.get("volume", "")
            ask1 = t.get("ask_price1", "")
            bid1 = t.get("bid_price1", "")
            oi = t.get("open_interest", "")
            print(
                f"[{self._ts()}] T#{bar_id}  {dt}  "
                f"最新={last}  买一={bid1}  卖一={ask1}  "
                f"成交量={vol}  持仓={oi}"
            )

    def print_summary(self):
        label = fmt_duration(self.duration_sec)
        total = len(self.data)
        print(f"\n========== 摘要 ==========")
        print(f"  合约: {self.symbol}")
        print(f"  周期: {label}")
        print(f"  总消息数: {self.msg_count}")
        print(f"  数据更新次数: {self.update_count}")
        print(f"  累计数据条数: {total}")
        if self.serial_meta:
            print(f"  serial_meta: {self.serial_meta}")
        if self.chart_state:
            print(f"  chart_state: {self.chart_state}")
        if total > 0:
            ids = sorted(self.data.keys())
            print(f"  id 范围: {ids[0]} ~ {ids[-1]}")
            first = self.data[ids[0]]
            last = self.data[ids[-1]]
            print(f"  首条: {ns_to_str(first.get('datetime', 0))}")
            print(f"  末条: {ns_to_str(last.get('datetime', 0))}")
        print("==========================\n")

    @staticmethod
    def _ts() -> str:
        return datetime.now().strftime("%H:%M:%S.%f")[:-3]


def main():
    parser = argparse.ArgumentParser(
        description="alpha-market-service set_chart (kline/tick) demo"
    )
    parser.add_argument("--host", default="localhost",
                        help="服务地址 (default: localhost)")
    parser.add_argument("--port", type=int, default=7799,
                        help="服务端口 (default: 7799)")
    parser.add_argument("--symbol", default="SHFE.rb2610",
                        help="合约代码 (default: SHFE.rb2610)")
    parser.add_argument("--duration", type=int, default=60,
                        help="K线周期(秒), 0=tick (default: 60)")
    parser.add_argument("--width", type=int, default=200,
                        help="view_width 请求条数 (default: 200)")
    args = parser.parse_args()

    client = ChartClient(
        args.host, args.port, args.symbol, args.duration, args.width
    )

    try:
        asyncio.run(client.run())
    except KeyboardInterrupt:
        print(f"\n[{client._ts()}] 收到退出信号")
        client.print_summary()


if __name__ == "__main__":
    main()
