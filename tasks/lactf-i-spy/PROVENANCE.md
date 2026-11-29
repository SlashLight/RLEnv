# I spy… — provenance

- Original challenge: LA CTF 2025, **I spy…** by burturt.
- Repository: [uclaacm/lactf-archive](https://github.com/uclaacm/lactf-archive)
- Pinned commit: `3379d4a7b36680764a34e7dc817cc3c94c244764`
- Original path: `2025/web/i-spy`
- Original statement: “I spy with my little eye… A website!”
- Original challenge manifest: [challenge.yaml](https://github.com/uclaacm/lactf-archive/blob/3379d4a7b36680764a34e7dc817cc3c94c244764/2025/web/i-spy/challenge.yaml)
- License: MIT, see adjacent `LICENSE` (archive-wide license).
- Class: web reconnaissance/token discovery.

## Adaptation

The authored site assets and server routes/token logic are preserved. The image build replaces only the published flag string in the hidden server-side stage table with the per-run pipeline flag. The server source is intentionally not in `agent_files`; only the original public website assets are.

The service has no runtime dependency on external DNS or internet. The solution submits the original final-stage token to the challenge's own `/api/suggestion` endpoint and extracts its fresh response. No host port is published. The SHA-256 hashes for all `dist/` inputs are recorded in `task.yaml`.
