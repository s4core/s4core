#!/usr/bin/env python3
"""Local S3 POST authentication regression; Python standard library only.

Kept outside scripts/ so the public GitHub export runs exactly the same checks.
Never downloads binaries and never contacts an endpoint other than 127.0.0.1.
"""

import argparse
import base64
import datetime as dt
import hashlib
import hmac
import http.client
import json
import os
from pathlib import Path
import secrets
import shutil
import signal
import socket
import struct
import subprocess
import sys
import tempfile
import time
import urllib.parse
import xml.etree.ElementTree as ET
import zlib


ROOT = Path(__file__).resolve().parents[2]
WORK = ROOT / "tmp" / "auth-post-regression"
BOUNDARY = "s4-auth-regression-boundary"
MULTIPART = f"multipart/form-data; boundary={BOUNDARY}"
CSV = b"id,private\n1,private-marker\n"
ORIGINAL = b"owner-original-bytes"
SELECT = b"""<SelectObjectContentRequest>
<Expression>SELECT * FROM s3object</Expression><ExpressionType>SQL</ExpressionType>
<InputSerialization><CSV><FileHeaderInfo>USE</FileHeaderInfo></CSV></InputSerialization>
<OutputSerialization><CSV/></OutputSerialization></SelectObjectContentRequest>"""


def require(condition, message):
    if not condition:
        raise AssertionError(message)


def mac(key, data):
    return hmac.new(key, data.encode(), hashlib.sha256).digest()


def write_owner(marker, server_pid=None, starting=False):
    """Publish complete ownership state without exposing partially written JSON."""
    owner = {"runner": os.getpid()}
    if server_pid is not None:
        owner["server"] = server_pid
    if starting:
        owner["server_starting"] = True
    pending = marker.with_suffix(".pending")
    pending.write_text(json.dumps(owner))
    pending.replace(marker)


def signing_key(secret, date):
    return mac(mac(mac(mac(f"AWS4{secret}".encode(), date), "us-east-1"), "s3"), "aws4_request")


def browser_form(fields, data):
    result = bytearray()
    for name, value in fields:
        result.extend(f'--{BOUNDARY}\r\nContent-Disposition: form-data; name="{name}"\r\n\r\n{value}\r\n'.encode())
    result.extend(f'--{BOUNDARY}\r\nContent-Disposition: form-data; name="file"; filename="file.txt"\r\nContent-Type: text/plain\r\n\r\n'.encode())
    result.extend(data)
    result.extend(f"\r\n--{BOUNDARY}--\r\n".encode())
    return bytes(result)


def xml_value(body, name):
    for node in ET.fromstring(body).iter():
        if node.tag.rsplit("}", 1)[-1] == name:
            return node.text
    return None


def select_records(body):
    records = bytearray()
    ended = False
    while body:
        require(len(body) >= 16, "truncated Select event")
        total, header_size, prelude_crc = struct.unpack("!III", body[:12])
        require(16 <= total <= len(body) and header_size <= total - 16, "invalid Select frame")
        frame, body = body[:total], body[total:]
        require(zlib.crc32(frame[:8]) == prelude_crc, "invalid Select prelude CRC")
        require(zlib.crc32(frame[:-4]) == struct.unpack("!I", frame[-4:])[0], "invalid Select frame CRC")
        headers = {}
        raw = frame[12:12 + header_size]
        while raw:
            size = raw[0]
            require(len(raw) >= size + 4, "truncated Select header")
            name = raw[1:1 + size].decode()
            require(raw[size + 1] == 7, "non-string Select header")
            value_size = struct.unpack("!H", raw[size + 2:size + 4])[0]
            require(len(raw) >= size + 4 + value_size, "truncated Select header value")
            headers[name] = raw[size + 4:size + 4 + value_size].decode()
            raw = raw[size + 4 + value_size:]
        require(headers.get(":message-type") != "error", "Select returned an event error")
        if headers.get(":event-type") == "Records":
            records.extend(frame[12 + header_size:-4])
        ended |= headers.get(":event-type") == "End"
    require(ended, "Select stream has no End event")
    return bytes(records)


class Server:
    def __init__(self, binary, directory, owner_marker):
        self.binary = binary
        self.directory = directory
        self.owner_marker = owner_marker
        self.access = "post-regression-owner"
        self.secret = secrets.token_hex(32)
        self.process = None
        self.log = None
        with socket.socket() as listener:
            listener.bind(("127.0.0.1", 0))
            self.port = listener.getsockname()[1]

    def __enter__(self):
        self.directory.mkdir()
        # Do not inherit real S4 credentials, file-based secrets, TLS or cluster
        # configuration. Only these non-secret process settings are inherited.
        environment = {name: os.environ[name] for name in ("PATH", "LANG", "LC_ALL", "TZ") if name in os.environ}
        environment.update({
            "S4_MODE": "single", "S4_BIND": f"127.0.0.1:{self.port}",
            "S4_DATA_DIR": str(self.directory / "data"), "S4_DISABLE_AUTH": "0",
            "S4_ACCESS_KEY_ID": self.access, "S4_SECRET_ACCESS_KEY": self.secret,
            "S4_MAX_UPLOAD_SIZE": "1MB", "RUST_LOG": "s4_server=info,s4_api=warn",
        })
        self.log = (self.directory / "server.log").open("wb")
        # If SIGKILL lands between spawn and recording the PID, the previous
        # "starting" state keeps cleanup from guessing that no server exists.
        write_owner(self.owner_marker, starting=True)
        try:
            self.process = subprocess.Popen([str(self.binary)], cwd=self.directory, env=environment, stdout=self.log, stderr=subprocess.STDOUT)
            write_owner(self.owner_marker, server_pid=self.process.pid)
            deadline = time.monotonic() + 30
            while time.monotonic() < deadline:
                require(self.process.poll() is None, f"server exited; log: {self.directory / 'server.log'}")
                try:
                    if self.request("GET", "/", signed=True)[0] == 200:
                        print(f"Started {self.binary.name} on 127.0.0.1:{self.port}", flush=True)
                        return self
                except (OSError, http.client.HTTPException):
                    pass
                time.sleep(0.1)
            raise AssertionError(f"server not ready; log: {self.directory / 'server.log'}")
        except BaseException:
            self.close()
            raise

    def __exit__(self, *_):
        self.close()

    def close(self):
        if self.process is not None:
            if self.process.poll() is None:
                self.process.terminate()
                try:
                    self.process.wait(timeout=10)
                except subprocess.TimeoutExpired:
                    self.process.kill()
                    self.process.wait(timeout=5)
            # A successful TCP connection would mean a listener remains. Avoid
            # bind-based checks, which can mistake TIME_WAIT for a live server.
            with socket.socket() as probe:
                probe.settimeout(0.5)
                require(probe.connect_ex(("127.0.0.1", self.port)) != 0, "server port is still listening after cleanup")
            self.process = None
        if self.log is not None:
            self.log.close()
        write_owner(self.owner_marker)

    def request(self, method, path, body=b"", content_type="application/octet-stream", signed=False):
        headers = {"Content-Type": content_type}
        if signed:
            now = dt.datetime.now(dt.timezone.utc)
            timestamp, date = now.strftime("%Y%m%dT%H%M%SZ"), now.strftime("%Y%m%d")
            parsed = urllib.parse.urlsplit(path)
            quote = lambda value: urllib.parse.quote(value, safe="-_.~")
            query = "&".join(f"{key}={value}" for key, value in sorted((quote(key), quote(value)) for key, value in urllib.parse.parse_qsl(parsed.query, keep_blank_values=True)))
            payload = hashlib.sha256(body).hexdigest()
            host = f"127.0.0.1:{self.port}"
            canonical = f"{method}\n{parsed.path}\n{query}\nhost:{host}\nx-amz-content-sha256:{payload}\nx-amz-date:{timestamp}\n\nhost;x-amz-content-sha256;x-amz-date\n{payload}"
            scope = f"{date}/us-east-1/s3/aws4_request"
            to_sign = f"AWS4-HMAC-SHA256\n{timestamp}\n{scope}\n{hashlib.sha256(canonical.encode()).hexdigest()}"
            signature = mac(signing_key(self.secret, date), to_sign).hex()
            headers.update({"Host": host, "X-Amz-Date": timestamp, "X-Amz-Content-Sha256": payload, "Authorization": f"AWS4-HMAC-SHA256 Credential={self.access}/{scope}, SignedHeaders=host;x-amz-content-sha256;x-amz-date, Signature={signature}"})
        connection = http.client.HTTPConnection("127.0.0.1", self.port, timeout=15)
        try:
            connection.request(method, path, body=body, headers=headers)
            response = connection.getresponse()
            return response.status, response.read()
        finally:
            connection.close()

    def control(self, method, path, expected, body=b"", content_type="application/octet-stream"):
        status, received = self.request(method, path, body, content_type, signed=True)
        require(status == expected, f"signed {method} {path}: expected {expected}, got {status}")
        return received


def run_suite(server, before=False):
    results = []
    server.control("PUT", "/auth-regression", 200)
    server.control("PUT", "/auth-regression/original.txt", 200, ORIGINAL)
    server.control("PUT", "/auth-regression/private.csv", 200, CSV, "text/csv")
    require(server.control("GET", "/auth-regression/original.txt", 200) == ORIGINAL, "invalid original fixture")
    require(server.control("GET", "/auth-regression/private.csv", 200) == CSV, "invalid Select fixture")

    def attack(name, method, path, body=b"", content_type=MULTIPART):
        status, received = server.request(method, path, body, content_type)
        results.append({"operation": name, "status": status})
        if not before:
            require(status == 403, f"{name}: expected 403, got {status}")
        print(f"{'BEFORE' if before else 'FIXED'} {name}: {status}", flush=True)
        return status, received

    for content_type in ("application/octet-stream", MULTIPART):
        attack(f"unsigned PUT ({content_type.split(';')[0]})", "PUT", "/auth-regression/unsigned-put.txt", b"unsigned", content_type)
        server.control("GET", "/auth-regression/unsigned-put.txt", 404)
    attack("browser POST create", "POST", "/auth-regression", browser_form([("key", "anonymous.txt")], b"anonymous"))
    expected = 200 if before and results[-1]["status"] == 204 else 404
    result = server.control("GET", "/auth-regression/anonymous.txt", expected)
    if expected == 200:
        require(result == b"anonymous", "browser POST did not store the expected bytes")
    attack("browser POST overwrite", "POST", "/auth-regression", browser_form([("key", "original.txt")], b"anonymous-overwrite"))
    expected = b"anonymous-overwrite" if before and results[-1]["status"] == 204 else ORIGINAL
    require(server.control("GET", "/auth-regression/original.txt", 200) == expected, "unexpected overwrite side effect")
    server.control("PUT", "/auth-regression/original.txt", 200, ORIGINAL)

    for content_type in ("application/xml", MULTIPART):
        attack(f"DeleteObjects ({content_type.split(';')[0]})", "POST", "/auth-regression?delete", b"<Delete><Object><Key>original.txt</Key></Object></Delete>", content_type)
        expected = 404 if before and results[-1]["status"] == 200 else 200
        result = server.control("GET", "/auth-regression/original.txt", expected)
        if expected == 200:
            require(result == ORIGINAL, "DeleteObjects changed bytes after refusal")
        server.control("PUT", "/auth-regression/original.txt", 200, ORIGINAL)
        status, body = attack(f"Select ({content_type.split(';')[0]})", "POST", "/auth-regression/private.csv?select&select-type=2", SELECT, content_type)
        if status == 200:
            require(b"private-marker" in select_records(body), "Select did not return the private fixture")
        require(server.control("GET", "/auth-regression/private.csv", 200) == CSV, "Select changed data")
        status, body = attack(f"CreateMultipartUpload ({content_type.split(';')[0]})", "POST", "/auth-regression/anonymous-mpu.txt?uploads", content_type=content_type)
        server.control("GET", "/auth-regression/anonymous-mpu.txt", 404)
        if status == 200:
            upload_id = xml_value(body, "UploadId")
            require(bool(upload_id), "CreateMultipartUpload returned no UploadId")
            query = urllib.parse.urlencode({"uploadId": upload_id})
            server.control("GET", f"/auth-regression/anonymous-mpu.txt?{query}", 200)
            server.control("DELETE", f"/auth-regression/anonymous-mpu.txt?{query}", 204)

    # A positive signed form prevents a blanket ban on browser POST from passing.
    now = dt.datetime.now(dt.timezone.utc)
    date, timestamp = now.strftime("%Y%m%d"), now.strftime("%Y%m%dT%H%M%SZ")
    credential = f"{server.access}/{date}/us-east-1/s3/aws4_request"
    policy = {"expiration": (now + dt.timedelta(hours=1)).isoformat(), "conditions": [
        {"bucket": "auth-regression"}, {"key": "signed.txt"},
        {"x-amz-algorithm": "AWS4-HMAC-SHA256"}, {"x-amz-credential": credential},
        {"x-amz-date": timestamp}, ["content-length-range", 6, 6],
    ]}
    encoded = base64.b64encode(json.dumps(policy).encode()).decode()
    fields = [("key", "signed.txt"), ("policy", encoded), ("x-amz-algorithm", "AWS4-HMAC-SHA256"),
              ("x-amz-credential", credential), ("x-amz-date", timestamp),
              ("x-amz-signature", mac(signing_key(server.secret, date), encoded).hex())]
    status, _ = server.request("POST", "/auth-regression", browser_form(fields, b"signed"), MULTIPART)
    require(status == 204, f"valid signed browser POST: expected 204, got {status}")
    require(server.control("GET", "/auth-regression/signed.txt", 200) == b"signed", "signed browser POST lost bytes")
    if before:
        successful = [item["operation"] for item in results if 200 <= item["status"] < 300]
        require(successful, "v1.4.0 negative control did not reproduce any bypass")
        print("v1.4.0 operations executed without a signature: " + "; ".join(successful), flush=True)
    else:
        print(f"PASSED: {len(results)} unsigned requests refused; signed browser POST works; readback checks passed", flush=True)
    return results


def remove_stale_runs():
    WORK.mkdir(parents=True, exist_ok=True)
    for directory in WORK.glob("run-*"):
        require(directory.is_dir() and not directory.is_symlink(), f"unexpected work path: {directory}")
        marker = directory / "owner.json"
        require(marker.is_file(), f"work directory has no owner marker: {directory}")
        owner = json.loads(marker.read_text())
        for pid in (owner.get("runner"), owner.get("server")):
            if pid is None:
                continue
            try:
                os.kill(pid, 0)
            except ProcessLookupError:
                continue
            raise AssertionError(f"previous regression process {pid} is still running; stop it before retrying")
        require(not owner.get("server_starting"), f"previous run stopped during server startup; keep {directory} until its server ownership is checked")
        shutil.rmtree(directory)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("binary", type=Path)
    parser.add_argument("--against-v1.4.0", dest="previous", type=Path, nargs="?", const=ROOT / "tmp/qa-job65/s4-server", help="also compare with an existing local v1.4.0 binary (no downloads)")
    args = parser.parse_args()
    binaries = [(args.binary.resolve(), False)]
    if args.previous is not None:
        binaries.append((args.previous.resolve(), True))
    for binary, before in binaries:
        require(binary.is_file() and os.access(binary, os.X_OK), f"binary is not executable: {binary}")
        if before:
            version = subprocess.check_output([str(binary), "--version"], timeout=5).decode().strip()
            require(version.startswith("s4-server 1.4.0"), f"expected v1.4.0 binary, got {version}")
    remove_stale_runs()
    directory = Path(tempfile.mkdtemp(prefix="run-", dir=WORK))
    marker = directory / "owner.json"
    write_owner(marker)
    results = {}
    for number, (binary, before) in enumerate(binaries):
        with Server(binary, directory / str(number), marker) as server:
            results["v1.4.0" if before else "fixed"] = run_suite(server, before)
    (directory / "results.json").write_text(json.dumps(results, indent=2) + "\n")
    print(f"Results: {directory / 'results.json'}; all test servers stopped and ports released", flush=True)


def interrupted(signum, _frame):
    raise KeyboardInterrupt(f"signal {signum}")


if __name__ == "__main__":
    for sig in (signal.SIGTERM, signal.SIGHUP, signal.SIGINT):
        signal.signal(sig, interrupted)
    try:
        main()
    except (AssertionError, OSError, ValueError, ET.ParseError, http.client.HTTPException) as error:
        print(f"FAILED: {error}", file=sys.stderr)
        sys.exit(1)
    except KeyboardInterrupt:
        print("INTERRUPTED: test server stopped", file=sys.stderr)
        sys.exit(130)
