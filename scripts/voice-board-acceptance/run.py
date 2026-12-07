#!/usr/bin/env python3
"""Drive the production Voice Server with deterministic local speech fixtures."""

import argparse
import asyncio
from contextlib import contextmanager
from datetime import datetime, timezone
import fcntl
from functools import partial
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from ipaddress import IPv4Address
import json
import os
from pathlib import Path
import shutil
import signal
import struct
import subprocess
import termios
from threading import Thread
from urllib.parse import urlencode
from urllib.request import ProxyHandler, Request, build_opener
from uuid import uuid4
import wave

import serial
from websockets.asyncio.client import connect
from websockets.asyncio.server import serve
from websockets.exceptions import ConnectionClosed

SAMPLE_RATE = 16_000
MIN_SPEECH_SAMPLES = 7_200  # Only applies to this synthetic ASR fixture.
SPEECH_REQUEST = "Please read the board acceptance reply."


def json_bytes(value):
    return json.dumps(value, ensure_ascii=False).encode()


def field(value):
    return struct.pack(">I", len(value)) + value


class Model(BaseHTTPRequestHandler):
    def __init__(self, reply, calls, *args):
        self.reply = reply
        self.calls = calls
        super().__init__(*args)

    def do_POST(self):
        request = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
        if self.path.endswith("/embeddings"):
            data = [{"index": 0, "object": "embedding", "embedding": [1.0, 0.0]}]
            body = json_bytes({"object": "list", "data": data, "model": "fixture"})
            mime = "application/json"
        else:
            self.calls.append("model")
            message = {"role": "assistant", "content": self.reply if request.get("stream") else "[]"}
            completion = {"id": "fixture", "created": 1, "model": "fixture"}
            if request.get("stream"):
                completion["object"] = "chat.completion.chunk"
                body = b""
                for delta, reason in ((message, None), ({}, "stop")):
                    completion["choices"] = [{"index": 0, "delta": delta, "finish_reason": reason}]
                    body += b"data: " + json_bytes(completion) + b"\n\n"
                body += b"data: [DONE]\n\n"
                mime = "text/event-stream"
            else:
                completion["object"] = "chat.completion"
                completion["choices"] = [{"index": 0, "message": message, "finish_reason": "stop"}]
                body = json_bytes(completion)
                mime = "application/json"
        self.send_response(200)
        self.send_header("Content-Type", mime)
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def log_message(self, fmt, *args):
        pass  # Voice Server records model timing with the associated turn.


async def transcribe(socket, log):
    await socket.recv()  # ASR opens with a configuration frame.
    samples = 0
    async for packet in socket:
        samples += (len(packet) - 8) // 2
        if packet[1] == 0x22:
            text = SPEECH_REQUEST if samples >= MIN_SPEECH_SAMPLES else ""
            print(f"ASR samples={samples} blank={not text}", file=log, flush=True)
            await socket.send(bytes.fromhex("11921000") + field(json_bytes({"result": {"text": text}})))
            return


async def synthesize(socket, pcm, reply, calls, log):
    async def send(event, identifier, payload=b"{}"):
        header = bytes.fromhex("11b40000" if event == 352 else "11941000")
        await socket.send(header + struct.pack(">I", event) + field(identifier) + field(payload))

    sent = False
    async for packet in socket:
        event, = struct.unpack_from(">I", packet, 4)
        if event == 1:
            await send(50, b"fixture")
            continue
        size, = struct.unpack_from(">I", packet, 8)
        identifier = packet[12:12 + size]
        if event == 100:
            sent = False
            await send(150, identifier)
        elif event == 200 and not sent:
            sent = True
            calls.append("tts")
            print(f"TTS samples={len(pcm) // 2}", file=log, flush=True)
            await send(350, identifier)
            for offset in range(0, len(pcm), 3200):
                await send(352, identifier, pcm[offset:offset + 3200])
            await send(351, identifier, json_bytes({"text": reply, "words": []}))
        elif event == 102:
            await send(152, identifier)
        elif event == 2:
            await send(52, b"fixture")
            return


@contextmanager
def voice_server(args, base, speech_port, model_port, run):
    env = {key: value for key, value in os.environ.items() if not key.startswith("URSA_")}
    env.update({
        "RUST_LOG": "warn,ursa::voice=debug",
        "URSA_BIND_ADDR": args.bind,
        "URSA_DATA_DIR": str(base / f"{run}-data"),
        "URSA_PROVIDER_FIXTURE_API_KEY": "fixture",
        "URSA_PROVIDER_SPEECH_API_KEY": "fixture",
        "URSA_PROVIDER_SPEECH_KIND": "volc_agent_plan",
        "URSA_TEXT_PROVIDER": "fixture",
        "URSA_TEXT_BASE_URL": f"http://127.0.0.1:{model_port}/v1",
        "URSA_TEXT_MODEL": "fixture",
        "URSA_TRANSCRIBE_PROVIDER": "speech",
        "URSA_TRANSCRIBE_BASE_URL": f"ws://127.0.0.1:{speech_port}/api/v3/plan/sauc/bigmodel_async",
        "URSA_TRANSCRIBE_MODEL": "fixture",
        "URSA_SYNTHESIZE_PROVIDER": "speech",
        "URSA_SYNTHESIZE_BASE_URL": f"ws://127.0.0.1:{speech_port}/api/v3/plan/tts/bidirection",
        "URSA_SYNTHESIZE_MODEL": "fixture",
    })
    with (base / f"{run}-server.log").open("w") as log:
        process = subprocess.Popen([args.server], cwd=base, env=env, stdout=log, stderr=log)
        try:
            yield process
        finally:
            if process.poll() is None:
                process.terminate()
                try:
                    process.wait(timeout=5)
                except subprocess.TimeoutExpired:
                    process.kill()
                    process.wait()


async def connected_to(address, process):
    for _ in range(40):
        if process.poll() is not None:
            raise RuntimeError(f"Voice Server exited with status {process.returncode}")
        try:
            return await connect(f"ws://{address}", proxy=None, open_timeout=1,
                                 additional_headers={"x-ursa-connection-id": str(uuid4())})
        except OSError:
            await asyncio.sleep(0.2)
    raise RuntimeError(f"Voice Server did not open {address}")


async def preflight(address, process, calls, pcm):
    link = await connected_to(address, process)
    try:
        for epoch, samples, expected in ((1, 3200, b""), (3, SAMPLE_RATE, pcm)):
            await link.send(json.dumps({"type": "acquire_floor", "epoch": epoch}))
            for _ in range(samples // 1600):
                await link.send(struct.pack("<Q", epoch) + bytes(3200))
            await link.send(json.dumps({"type": "commit_floor", "epoch": epoch}))
            received = bytearray()
            while True:
                message = await asyncio.wait_for(link.recv(), timeout=5)
                if isinstance(message, bytes):
                    packet_epoch, _ = struct.unpack_from("<QQ", message)
                    if packet_epoch != epoch or not expected:
                        raise RuntimeError("Unexpected audio from the short press or wrong epoch")
                    received.extend(message[16:])
                    continue
                event = json.loads(message)
                if event["type"] == "segment_end":
                    await link.send(json.dumps({"type": "playback_ack", "epoch": epoch,
                                                "segment": event["segment"]}))
                if event["type"] == "turn_failed":
                    raise RuntimeError(f"Preflight turn {epoch} failed")
                if event["type"] == "turn_ended" and event["epoch"] == epoch:
                    break
            if received != expected or (not expected and calls):
                raise RuntimeError(f"Unexpected model calls or PCM in preflight turn {epoch}")
    finally:
        await link.close()


@contextmanager
def configure_device(ip, bind, backup):
    opener = build_opener(ProxyHandler({}))
    url = f"http://{ip}/api/server"

    def read(payload=None):
        with opener.open(Request(url, data=payload), timeout=5) as response:
            return json.load(response)

    def save(host, port, path):
        values = {"host": host, "port": str(port), "path": path}
        reported = read(urlencode(values).encode())
        if {key: str(reported[key]) for key in values} != values:
            raise RuntimeError("Device did not confirm the server address")

    previous = read()
    if not previous.get("host"):
        raise RuntimeError("Set an initial Voice Server address on the device so it can be restored via its management API")
    backup.write_text(json.dumps(previous, indent=2) + "\n")
    try:
        host, port = bind.rsplit(":", 1)
        save(host, port, "")
        yield
    finally:
        try:
            save(previous["host"], previous["port"], previous.get("path", ""))
        except (OSError, KeyError, ValueError, RuntimeError) as error:
            raise RuntimeError(f"Cannot restore the device address. Restore it from {backup}") from error
        print("Restored the device's original Voice Server address.")


async def board_run(args, base, process, stop):
    lsof = shutil.which("lsof")
    if lsof and subprocess.run([lsof, "-t", "--", args.serial], capture_output=True).stdout:
        raise RuntimeError(f"Close the existing serial monitor for {args.serial}")
    port = serial.Serial(baudrate=115200, timeout=0, exclusive=True)
    port.port = args.serial
    port.dtr = False
    port.rts = False
    with port:
        fcntl.ioctl(port.fileno(), termios.TIOCEXCL)
        with configure_device(args.board_ip, args.bind, base / "previous-server.json"):
            print("Use BOOT to start speech. Tap BOOT during playback to stop. Press Ctrl-C to finish.", flush=True)
            buffered = bytearray()
            with (base / "serial.log").open("w") as log:
                while not stop.is_set():
                    if process.poll() is not None:
                        raise RuntimeError("Voice Server stopped during the board run")
                    buffered.extend(port.read(port.in_waiting))
                    while (end := buffered.find(b"\n")) != -1:
                        timestamp = datetime.now(timezone.utc).isoformat(timespec="milliseconds")
                        print(timestamp, buffered[:end].decode(errors="replace").rstrip(), file=log, flush=True)
                        del buffered[:end + 1]
                    await asyncio.sleep(0.02)


async def run(args):
    base = args.output.resolve()
    base.mkdir(mode=0o700, parents=True)
    with wave.open(str(args.wav), "rb") as spoken:
        if (spoken.getframerate(), spoken.getnchannels(), spoken.getsampwidth()) != (SAMPLE_RATE, 1, 2):
            raise ValueError("Use a 16 kHz, mono, signed 16-bit PCM WAV")
        if not 1 <= spoken.getnframes() <= 30 * SAMPLE_RATE:
            raise ValueError("Use a speech clip of up to 30 seconds")
        pcm = spoken.readframes(spoken.getnframes())
    stop = asyncio.Event()
    for sig in (signal.SIGINT, signal.SIGTERM):
        asyncio.get_running_loop().add_signal_handler(sig, stop.set)
    calls = []
    with (base / "providers.log").open("w") as log:
        async def provider(socket):
            try:
                if "/tts/" in socket.request.path:
                    await synthesize(socket, pcm, args.reply, calls, log)
                else:
                    await transcribe(socket, log)
            except ConnectionClosed:
                pass

        handler = partial(Model, args.reply, calls)
        with ThreadingHTTPServer(("127.0.0.1", 0), handler) as model:
            worker = Thread(target=model.serve_forever, daemon=True)
            worker.start()
            try:
                async with serve(provider, "127.0.0.1", 0) as speech:
                    model_port = model.server_port
                    speech_port = speech.sockets[0].getsockname()[1]
                    with voice_server(args, base, speech_port, model_port, "preflight") as server:
                        await preflight(args.bind, server, calls, pcm)
                    print(f"Preflight passed. Evidence: {base}", flush=True)
                    if not args.check and not stop.is_set():
                        with voice_server(args, base, speech_port, model_port, "board") as server:
                            link = await connected_to(args.bind, server)
                            await link.close()
                            await board_run(args, base, server, stop)
            finally:
                model.shutdown()
                worker.join()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--server", type=lambda name: Path(name).resolve(), required=True)
    parser.add_argument("--wav", type=Path, required=True)
    parser.add_argument("--reply", default="This is the Ursa board acceptance reply.")
    parser.add_argument("--bind", default="127.0.0.1:8080", help="Mac/Linux host address reachable by the board")
    parser.add_argument("--serial", help="Device serial path")
    parser.add_argument("--board-ip", type=IPv4Address)
    parser.add_argument("--output", type=Path, required=True, help="New evidence directory")
    parser.add_argument("--check", action="store_true", help="Run the production preflight without a board")
    args = parser.parse_args()
    if not args.check and (not args.serial or not args.board_ip):
        parser.error("Board runs require --serial and --board-ip")
    try:
        host, port = args.bind.rsplit(":", 1)
        ip = IPv4Address(host)
        if not 1 <= int(port) <= 65535 or ip.is_unspecified or (ip.is_loopback and not args.check):
            raise ValueError
    except ValueError:
        parser.error("Use IPv4:port for --bind, with a LAN IPv4 address for a board run")
    os.umask(0o077)
    asyncio.run(run(args))


if __name__ == "__main__":
    main()
