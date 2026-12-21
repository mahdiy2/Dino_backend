"""Loopback HTTP uploads against isolated fixtures. Never contact an object store."""
import asyncio
import hashlib
import threading
import time
import wave
from pathlib import Path


class FixtureStorage:
    def __init__(self, directory):
        self.directory = Path(directory)
        self.writes = 0
        self.bytes = 0
        self.lock = threading.Lock()

    def bucket_exists(self, _bucket):
        return True

    def put_object(self, *, data, length, object_name, **kwargs):
        # Exclusive create catches a second put for the same replay identity.
        path = self.directory / hashlib.sha256(object_name.encode()).hexdigest()
        with path.open("xb") as target:
            while chunk := data.read(128 * 1024):
                target.write(chunk)
            if target.tell() != length:
                raise ValueError("Incomplete fixture upload")
        with self.lock:
            self.writes += 1
            self.bytes += length


def prepare(directory, size_mib):
    path = directory / "fixture.multipart"
    with path.open("wb") as stream:
        stream.write(b'--dinobench\r\nContent-Disposition: form-data; name="file"; filename="clip.wav"\r\n'
                     b'Content-Type: audio/wav\r\n\r\n')
        with wave.open(stream, "wb") as audio:
            audio.setparams((1, 2, 44100, 0, "NONE", "not compressed"))
            for _ in range(size_mib * 8):
                audio.writeframesraw(bytes(128 * 1024))
        stream.write(b"\r\n--dinobench--\r\n")
    return path


async def run(path, urls, tokens, count, group):
    import requests

    def submit(index):
        actor = index % group
        url = urls[index % len(urls)]
        assert url.startswith("http://127.0.0.1:")
        url += "/api/groups/1/attachments" if index % 2 else "/api/messages/attachments"
        headers = {"Authorization": "Bearer " + tokens[actor], "Idempotency-Key": f"upload-{index}",
                   "X-Dino-Media-Replay": "1", "Content-Type": "multipart/form-data; boundary=dinobench"}
        busy = 0
        start = time.monotonic()
        result = None
        with requests.Session() as client:
            client.trust_env = False
            for _ in range(2):
                while True:
                    with path.open("rb") as source:
                        response = client.post(url, headers=headers, data=source, timeout=30, allow_redirects=False)
                    if response.status_code != 503 or response.headers.get("Retry-After") != "2":
                        break
                    busy += 1
                    if time.monotonic() - start > 60:
                        raise RuntimeError("Upload admission did not recover")
                    time.sleep(2)
                if response.status_code != 201 or response.headers.get("X-Dino-Media-Replay") != "1":
                    raise RuntimeError(f"Unexpected upload status {response.status_code}")
                attachment = response.json()["attachment"]
                if result is not None and result != attachment:
                    raise RuntimeError("Upload replay differed")
                result = attachment
        return busy, time.monotonic() - start

    return await asyncio.gather(*(asyncio.to_thread(submit, index) for index in range(count)))
