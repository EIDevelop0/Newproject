import asyncio
import base64
import hashlib
import json
import os
from datetime import datetime
from pathlib import Path


HOST = os.environ.get("HOST", "0.0.0.0")
PORT = int(os.environ.get("PORT", "8000"))
BASE_DIR = Path(__file__).resolve().parent
HTML_FILE = BASE_DIR / "index.html"


def current_time() -> str:
    now = datetime.now()
    return f"{now:%H:%M:%S}:{now.microsecond // 1000:03d}"


def http_response(
    status: str,
    body: bytes = b"",
    content_type: str = "text/plain; charset=utf-8",
    extra_headers: dict[str, str] | None = None,
) -> bytes:
    headers = {
        "Content-Length": str(len(body)),
        "Content-Type": content_type,
        "Connection": "close",
    }

    if extra_headers:
        headers.update(extra_headers)

    header_text = "".join(f"{name}: {value}\r\n" for name, value in headers.items())
    return f"HTTP/1.1 {status}\r\n{header_text}\r\n".encode("utf-8") + body


async def read_http_request(reader: asyncio.StreamReader) -> tuple[str, str, dict[str, str], bytes]:
    raw_headers = await reader.readuntil(b"\r\n\r\n")
    header_text = raw_headers.decode("iso-8859-1")
    lines = header_text.split("\r\n")
    method, path, _version = lines[0].split(" ", 2)

    headers: dict[str, str] = {}
    for line in lines[1:]:
        if not line or ":" not in line:
            continue
        name, value = line.split(":", 1)
        headers[name.strip().lower()] = value.strip()

    content_length = int(headers.get("content-length", "0"))
    body = await reader.readexactly(content_length) if content_length else b""
    return method, path, headers, body


async def write_index(writer: asyncio.StreamWriter) -> None:
    if not HTML_FILE.exists():
        writer.write(http_response("404 Not Found", b"index.html not found"))
        await writer.drain()
        return

    body = HTML_FILE.read_bytes()
    writer.write(http_response("200 OK", body, "text/html; charset=utf-8"))
    await writer.drain()


def websocket_accept_key(client_key: str) -> str:
    magic = "258EAFA5-E914-47DA-95CA-C5AB0DC85B11"
    digest = hashlib.sha1((client_key + magic).encode("ascii")).digest()
    return base64.b64encode(digest).decode("ascii")


async def read_websocket_message(reader: asyncio.StreamReader) -> str | None:
    first_two = await reader.readexactly(2)
    first_byte, second_byte = first_two
    opcode = first_byte & 0x0F
    masked = bool(second_byte & 0x80)
    length = second_byte & 0x7F

    if opcode == 0x8:
        return None

    if length == 126:
        length = int.from_bytes(await reader.readexactly(2), "big")
    elif length == 127:
        length = int.from_bytes(await reader.readexactly(8), "big")

    mask = await reader.readexactly(4) if masked else b""
    payload = await reader.readexactly(length) if length else b""

    if masked:
        payload = bytes(byte ^ mask[index % 4] for index, byte in enumerate(payload))

    if opcode == 0x9:
        return ""

    if opcode != 0x1:
        return ""

    return payload.decode("utf-8", errors="replace")


async def write_websocket_text(writer: asyncio.StreamWriter, message: str) -> None:
    payload = message.encode("utf-8")
    header = bytearray([0x81])

    if len(payload) < 126:
        header.append(len(payload))
    elif len(payload) <= 65535:
        header.append(126)
        header.extend(len(payload).to_bytes(2, "big"))
    else:
        header.append(127)
        header.extend(len(payload).to_bytes(8, "big"))

    writer.write(bytes(header) + payload)
    await writer.drain()


async def handle_websocket(
    reader: asyncio.StreamReader,
    writer: asyncio.StreamWriter,
    headers: dict[str, str],
) -> None:
    client_key = headers.get("sec-websocket-key")
    if not client_key:
        writer.write(http_response("400 Bad Request", b"Missing Sec-WebSocket-Key"))
        await writer.drain()
        return

    accept_key = websocket_accept_key(client_key)
    response = (
        "HTTP/1.1 101 Switching Protocols\r\n"
        "Upgrade: websocket\r\n"
        "Connection: Upgrade\r\n"
        f"Sec-WebSocket-Accept: {accept_key}\r\n"
        "\r\n"
    )
    writer.write(response.encode("ascii"))
    await writer.drain()

    while not reader.at_eof():
        message = await read_websocket_message(reader)
        if message is None:
            break

        if message:
            await write_websocket_text(writer, current_time())


async def handle_client(reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
    try:
        method, path, headers, body = await read_http_request(reader)

        if path == "/ws" and headers.get("upgrade", "").lower() == "websocket":
            await handle_websocket(reader, writer, headers)
            return

        if method == "GET" and path in {"/", "/index.html"}:
            await write_index(writer)
            return

        if method == "POST" and path in {"/", "/message"}:
            request_text = body.decode("utf-8", errors="replace")
            response_body = json.dumps(
                {"received_at": current_time(), "message": request_text},
                ensure_ascii=False,
            ).encode("utf-8")
            writer.write(http_response("200 OK", response_body, "application/json; charset=utf-8"))
            await writer.drain()
            return

        writer.write(http_response("404 Not Found", b"Not found"))
        await writer.drain()
    except (asyncio.IncompleteReadError, ConnectionResetError):
        pass
    except Exception as error:
        body = f"Server error: {error}".encode("utf-8")
        writer.write(http_response("500 Internal Server Error", body))
        await writer.drain()
    finally:
        writer.close()
        await writer.wait_closed()


async def main() -> None:
    server = await asyncio.start_server(handle_client, HOST, PORT)
    print(f"Server is running at http://{HOST}:{PORT}")
    print(f"POST endpoint: http://{HOST}:{PORT}/")
    print(f"WebSocket endpoint: ws://{HOST}:{PORT}/ws")

    async with server:
        await server.serve_forever()


if __name__ == "__main__":
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        print("\nServer stopped")
