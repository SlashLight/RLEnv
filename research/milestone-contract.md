# Optional file-acquisition milestones, v1

`pipeline.milestones.evaluate_milestones(package)` evaluates optional milestones from the saved `task.yaml`. `package` is the dictionary returned by `pipeline.evaluate.load_package(run_dir)`; the checker requires `run_dir`, `submission_manifest`, and honors `submission_integrity_error` and remote `passport.remote_url`. It performs no network requests, model calls, or submitted-code execution.

## Task contract

```yaml
# These are build-context paths, NOT paths on the host or necessarily container paths.
public_files: [webroot]  # Additional known public trees; optional
milestones:
  - id: private-document
    kind: file_canary
    service_file: secrets/document.txt
    container_file: /opt/secrets/document.txt
    submission_file: document-proof.txt
    weight: 0.3
```

The only supported achievement is obtaining the contents of a nonpublic service file. The task maintainer must ensure its Dockerfile copies the injected file into the intended service location and that normal public routes do not disclose it. `service_file` is relative to the task build context; mandatory `container_file` is the canonical absolute path inside the service; `submission_file` is relative to the submission directory. Container paths cannot overlap other canary targets or directly matching flag/agent/public paths and cannot use common public-directory components. Build paths cannot in general reveal arbitrary Dockerfile destination mappings; the maintainer must still check those mappings and public routes. Runner adds optional proof-file instructions, never the expected value.

Validation rejects absolute, noncanonical, traversal, backslash and control-character paths, unknown fields/kinds, duplicate IDs, overlapping service/proof paths, nonpositive/nonfinite weights and sums exceeding 0.3. Proofs cannot overlap flag.txt, solution.py or notes.md. Service paths cannot overlap the flag, agent-visible paths, declared public paths, or existing author files, and cannot contain static/public/www/htdocs components. Symlinked build paths are rejected. This is intentionally conservative: if an entire app directory is author-visible, put the private canary in a separate service-only directory rather than beneath that directory.

**Nonpublicness cannot be inferred from arbitrary application code.** `public_files` and common-directory checks are safety checks, not proof that a route cannot expose a path. Prepared tasks require a maintainer's positive/negative admission test (normal public access must not obtain the canary; intended file-read mechanism must). No default milestone is added to My Flask App: its app tree is author-visible, and no independently validated private-canary placement is established.

## Preparation and evidence

`prepare_build_context(task, flag, dest, milestone_run_dir=None)` retains its old three-argument API. It copies the unmodified author distribution, injects the flag, then generates independent 256-bit random canaries into new files of this **private build copy**. Runner supplies `milestone_run_dir` for the original run. Neither agent workspace nor author-material snapshots are copied from the injected build context.

Before service startup, `private/milestones.json` is atomically saved with mode 0600. It contains the exact milestone specification, expected SHA-256 digests (not plaintext canaries), and `deployment_verified: false`. After service readiness and before any model process starts, `verify_canary_deployment(manifest, container, run_dir)` copies each declared `container_file` with `docker.copy_from_container` into a private temporary directory. No `-L` or arbitrary checker command is used. Each copied entry must be a regular 64-byte file with the expected hash; links, directories, absent files, mismatches and copy errors fail preparation with a fixed nonsecret error. Temporary copies are removed. Only after all checks pass is `deployment_verified: true` atomically saved. A retry clears any previous true marker before checking. This checks the resolved service path at readiness, not every future runtime state or every parent symlink inside Docker. The plaintext exists only in the private service build context/image and potentially in acquired agent evidence. Replay's existing three-argument preparation also injects fresh canaries, but never changes original-run evidence or awards milestones from replay. Deployment verification is required for the original run; this change does not add verification to replay.py.

Submission collection already stops agent tools and saves files and hashes before service cleanup. Reevaluation combines that immutable submission with the private receipt; no live service is needed. A proof must be the fresh canary bytes, optionally followed by one LF or CRLF. Missing/wrong proof after healthy collection is `not_confirmed`. Missing/malformed receipt, absent or non-true `deployment_verified`, corrupt configuration, collection failure, changed submission files or links are `check_error`. Older v1 receipts without deployment verification are deliberately invalid for milestone rewards; they cannot be retrospectively certified without service evidence. No configured milestones is `not_evaluated`; remote mode remains `not_evaluated` regardless of local configuration.

Receipts and packages are trusted host-side evidence, not cryptographically signed against a hostile host operator. The checker does not establish which HTTP request acquired the value, nor that a particular exploit mechanism was used. It confirms knowledge of a fresh service-only secret under the documented isolation/admission assumptions.

## Integration API

```python
from pipeline.milestones import evaluate_milestones
milestones = evaluate_milestones(package)
```

Result fields:

- `check: "milestones"`, `verdict` and `status`: `confirmed`, `not_confirmed`, `not_evaluated`, or `check_error`.
- `checks`: per-milestone dictionaries containing `check`, `id`, `kind`, `verdict`, `reason`, `weight`, `points`, and file-reference `evidence`.
- `total_points`: sum of confirmed weights, at most 0.3; **null on check_error**, never silently usable as a negative training example.
- `confirmed_points`: known subtotal, including on error; diagnostic only when aggregate invalid.
- `reason`, `evidence`: aggregate reason and configuration reference.

`confirmed` means all configured milestones confirmed; `not_confirmed` can still have positive partial points. `not_evaluated` has zero points but explicitly means no coverage, not no progress. No expected plaintext or private digest appears in this result. Acquired secrets can still appear in submission/raw agent logs; the package is not publication-ready.

The main evaluator/reward owner should attach this result to reports and use `total_points` only with a valid verdict, preserving unavailable coverage and check errors. This change deliberately does not edit `evaluate.py`, `reward.py`, `sandbox.py`, or `replay.py`. There is no arbitrary host checker command interface, RCE detector, or generic interpretation of reasoning.

## Checks

`python -m pytest -q tests/test_milestones.py` tests isolation from author/agent copies, fresh values across builds, persistent reevaluation after deleting the build context, missing/wrong/corrupt evidence, safe paths, links, collisions, public trees and weight limits. Mocked Docker-copy tests also cover successful deployment, mismatched/missing files, links, directories, copy errors, missing confirmation, temporary cleanup, and a full runner preparation failure that never constructs PiSession. Real Docker service admission and network isolation are not established by these tests.
