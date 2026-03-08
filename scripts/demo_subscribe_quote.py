#!/usr/bin/env python3
"""
alpha-market-service WebSocket client demo
- subscribe_quote: subscribe to real-time quote updates
- Receives diff-protocol JSON pushes

Usage:
    python demo_subscribe_quote.py
    python demo_subscribe_quote.py --host localhost --port 7799 --symbols SHFE.rb2510,SHFE.au2506

Requires:
    pip install websockets>=8.1
"""

import argparse
import asyncio
import json
import sys
from datetime import datetime

try:
    import websockets
except ImportError:
    print("需要安装 websockets:")
    print("  pip install 'websockets>=8.1'")
    sys.exit(1)


class QuoteClient:
    def __init__(self, host: str, port: int, symbols: list[str]):
        self.url = f"ws://{host}:{port}/ws"
        self.symbols = symbols
        self.quotes: dict[str, dict] = {}
        self.msg_count = 0

    async def run(self):
        print(f"正在连接 {self.url} ...")
        print(f"订阅合约: {self.symbols}")
        print("按 Ctrl+C 退出\n")

        try:
            async with websockets.connect(self.url, ping_interval=30, ping_timeout=10) as ws:
                print(f"[{self._ts()}] 已连接 {self.url}")

                sub_msg = {
                    "aid": "subscribe_quote",
                    "ins_list": ",".join(self.symbols),
                }
                await ws.send(json.dumps(sub_msg))
                print(f"[{self._ts()}] 订阅请求已发送: {self.symbols}")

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
            print(f"[{self._ts()}] 无法解析: {message}")
            return

        aid = pack.get("aid")

        if aid == "rsp_login":
            print(f"[{self._ts()}] 登录响应: session={pack.get('session_id')}")
            return

        if aid != "rtn_data":
            print(f"[{self._ts()}] 收到消息: {json.dumps(pack, ensure_ascii=False)}")
            return

        data_list = pack.get("data", [])
        if not isinstance(data_list, list):
            return

        has_quote = False
        for d in data_list:
            if not isinstance(d, dict):
                continue
            quotes = d.get("quotes")
            if not quotes or not isinstance(quotes, dict):
                continue
            has_quote = True
            for symbol, diff in quotes.items():
                if not isinstance(diff, dict):
                    continue
                if symbol not in self.quotes:
                    self.quotes[symbol] = {}
                self._apply_diff(self.quotes[symbol], diff)
                self._print_quote(symbol)
                print(message)

        if not has_quote and self.msg_count <= 5:
            keys = set()
            for d in data_list:
                if isinstance(d, dict):
                    keys.update(d.keys())
            print(f"[{self._ts()}] rtn_data (无 quotes): keys={keys}")

    def _print_quote(self, symbol: str):
        q = self.quotes[symbol]
        last = q.get("last_price", "N/A")
        dt = q.get("datetime", "N/A")
        vol = q.get("volume", "N/A")
        ask1 = q.get("ask_price1", "N/A")
        bid1 = q.get("bid_price1", "N/A")
        oi = q.get("open_interest", "N/A")
        high = q.get("highest", "N/A")
        low = q.get("lowest", "N/A")

        print(
            f"[{self._ts()}] #{self.msg_count} {symbol}  "
            f"最新={last}  买一={bid1}  卖一={ask1}  "
            f"最高={high}  最低={low}  "
            f"成交量={vol}  持仓={oi}  时间={dt}"
        )

    def _apply_diff(self, target: dict, diff):
        """递归合并 diff 到本地快照"""
        if not isinstance(diff, dict):
            return
        for k, v in diff.items():
            if isinstance(v, dict) and isinstance(target.get(k), dict):
                self._apply_diff(target[k], v)
            else:
                target[k] = v

    def print_summary(self):
        if not self.quotes:
            print("  (无数据)")
            return
        print("\n========== 最终快照 ==========")
        for sym, q in sorted(self.quotes.items()):
            print(f"\n  {sym}:")
            for k, v in sorted(q.items()):
                print(f"    {k}: {v}")
        print("==============================\n")

    @staticmethod
    def _ts() -> str:
        return datetime.now().strftime("%H:%M:%S.%f")[:-3]


def main():
    parser = argparse.ArgumentParser(description="alpha-market-service quote subscriber demo")
    parser.add_argument("--host", default="localhost", help="服务地址 (default: localhost)")
    parser.add_argument("--port", type=int, default=7799, help="服务端口 (default: 7799)")
    parser.add_argument(
        "--symbols",
        default="SHFE.rb2610,SHFE.au2606",
        help="逗号分隔的合约列表 (default: SHFE.rb2510,SHFE.au2506)",
    )
    args = parser.parse_args()

    symbols = [s.strip() for s in args.symbols.split(",") if s.strip()]
    client = QuoteClient(args.host, args.port, symbols)

    try:
        asyncio.run(client.run())
    except KeyboardInterrupt:
        print(f"\n[{client._ts()}] 收到退出信号，共接收 {client.msg_count} 条消息")
        client.print_summary()


if __name__ == "__main__":
    main()
