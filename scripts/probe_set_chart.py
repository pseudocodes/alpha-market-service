#!/usr/bin/env python3
"""
alpha-market-service set_chart protocol probe

Sends a set_chart request and prints all raw JSON messages (send & recv)
with pretty-printed formatting for protocol debugging.

Usage:
    # 1-minute kline
    python probe_set_chart.py --symbol SHFE.rb2610 --duration 60

    # tick data
    python probe_set_chart.py --symbol SHFE.rb2610 --duration 0

    # 15-minute kline, 10 bars, wait 15 seconds
    python probe_set_chart.py --symbol SHFE.rb2610 --duration 900 --width 10 --timeout 15

    # save raw messages to file
    python probe_set_chart.py --symbol SHFE.rb2610 --duration 60 --output probe.jsonl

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
    print("pip install 'websockets>=8.1'")
    sys.exit(1)


def ts() -> str:
    return datetime.now().strftime("%H:%M:%S.%f")[:-3]


def pp(obj, prefix="") -> str:
    """Pretty-print JSON with optional prefix on each line."""
    s = json.dumps(obj, ensure_ascii=False, indent=2)
    if prefix:
        s = "\n".join(prefix + line for line in s.split("\n"))
    return s


async def run(args):
    url = f"ws://{args.host}:{args.port}/ws"
    chart_id = f"probe_{uuid.uuid4().hex[:8]}"
    dur_ns = args.duration * 1_000_000_000

    request = {
        "aid": "set_chart",
        "chart_id": chart_id,
        "ins_list": args.symbol,
        "duration": dur_ns,
        "view_width": args.width,
    }

    release = {
        "aid": "set_chart",
        "chart_id": chart_id,
        "ins_list": "",
        "duration": dur_ns,
        "view_width": args.width,
    }

    fp = None
    if args.output:
        fp = open(args.output, "w", encoding="utf-8")

    def log_send(payload):
        row = {"dir": ">>>SEND", "ts": ts(), "payload": payload}
        print(f"\n\033[33m{'='*60}\033[0m")
        print(f"\033[33m>>> SEND  [{ts()}]\033[0m")
        print(pp(payload, "    "))
        if fp:
            fp.write(json.dumps(row, ensure_ascii=False) + "\n")
            fp.flush()

    def log_recv(raw, parsed=None):
        row = {"dir": "<<<RECV", "ts": ts(), "raw_len": len(raw)}
        print(f"\n\033[36m{'='*60}\033[0m")
        print(f"\033[36m<<< RECV  [{ts()}]  ({len(raw)} bytes)\033[0m")
        if parsed:
            aid = parsed.get("aid", "?")
            print(f"    aid: {aid}")
            if aid == "rtn_data":
                data = parsed.get("data", [])
                print(f"    data array length: {len(data)}")
                for i, d in enumerate(data):
                    if not isinstance(d, dict):
                        print(f"    data[{i}]: {d}")
                        continue
                    keys = list(d.keys())
                    print(f"    data[{i}] keys: {keys}")
                    for k, v in d.items():
                        if isinstance(v, dict):
                            summarize_dict(k, v, depth=2)
                        else:
                            print(f"      {k}: {v}")
            else:
                print(pp(parsed, "    "))
            row["parsed"] = parsed
        else:
            print(f"    (raw) {raw[:200]}{'...' if len(raw) > 200 else ''}")
            row["raw"] = raw[:500]
        if fp:
            fp.write(json.dumps(row, ensure_ascii=False) + "\n")
            fp.flush()

    def summarize_dict(key, obj, depth=0, indent=6):
        pad = " " * indent
        if key in ("data",) and isinstance(obj, dict) and len(obj) > 5:
            ids = sorted(obj.keys(), key=lambda x: int(x) if x.isdigit() else x)
            print(f"{pad}{key}: ({len(ids)} entries) [{ids[0]}..{ids[-1]}]")
            first_id = ids[0]
            print(f"{pad}  sample [{first_id}]:")
            print(pp(obj[first_id], pad + "    "))
            return
        if depth > 3:
            print(f"{pad}{key}: {json.dumps(obj, ensure_ascii=False)[:120]}")
            return
        print(f"{pad}{key}:")
        for k, v in obj.items():
            if isinstance(v, dict):
                summarize_dict(k, v, depth + 1, indent + 2)
            else:
                print(f"{pad}  {k}: {v}")

    msg_count = 0

    print(f"[{ts()}] Connecting to {url}")
    print(f"[{ts()}] chart_id={chart_id}  symbol={args.symbol}  "
          f"duration={args.duration}s ({dur_ns}ns)  width={args.width}")
    print(f"[{ts()}] timeout={args.timeout}s  max_messages={args.max_msgs}")

    try:
        async with websockets.connect(url, ping_interval=30, ping_timeout=10, max_size=None) as ws:
            print(f"\n[{ts()}] Connected\n")

            log_send(request)
            await ws.send(json.dumps(request))

            deadline = asyncio.get_event_loop().time() + args.timeout

            while asyncio.get_event_loop().time() < deadline and msg_count < args.max_msgs:
                try:
                    msg = await asyncio.wait_for(ws.recv(), timeout=1.0)
                except asyncio.TimeoutError:
                    continue

                msg_count += 1
                try:
                    parsed = json.loads(msg)
                except json.JSONDecodeError:
                    parsed = None
                log_recv(msg, parsed)

            print(f"\n\033[35m{'='*60}\033[0m")
            print(f"\033[35m[{ts()}] Releasing chart (unsubscribe)\033[0m")
            log_send(release)
            await ws.send(json.dumps(release))

            try:
                msg = await asyncio.wait_for(ws.recv(), timeout=2.0)
                msg_count += 1
                try:
                    parsed = json.loads(msg)
                except json.JSONDecodeError:
                    parsed = None
                log_recv(msg, parsed)
            except asyncio.TimeoutError:
                pass

    except websockets.ConnectionClosed as e:
        print(f"\n[{ts()}] Connection closed: code={e.code} reason={e.reason}")
    except OSError as e:
        print(f"\n[{ts()}] Connection failed: {e}")
    finally:
        if fp:
            fp.close()

    print(f"\n[{ts()}] Done. Total messages received: {msg_count}")


def main():
    parser = argparse.ArgumentParser(
        description="set_chart protocol probe — shows raw send/recv messages"
    )
    parser.add_argument("--host", default="localhost")
    parser.add_argument("--port", type=int, default=7799)
    parser.add_argument("--symbol", default="SHFE.rb2610")
    parser.add_argument("--duration", type=int, default=60,
                        help="K-line duration in seconds, 0=tick")
    parser.add_argument("--width", type=int, default=10,
                        help="view_width (default: 10)")
    parser.add_argument("--timeout", type=float, default=10.0,
                        help="seconds to wait for messages")
    parser.add_argument("--max-msgs", type=int, default=50,
                        help="max messages to receive")
    parser.add_argument("--output", "-o", default="",
                        help="save raw messages to JSONL file")
    args = parser.parse_args()

    try:
        asyncio.run(run(args))
    except KeyboardInterrupt:
        print(f"\n[{ts()}] Interrupted")


if __name__ == "__main__":
    main()
