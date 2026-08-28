# SoftwareX Review Issue Plan

This document is a decision list, not a submission schedule. It was re-audited against the current code, documentation, tests, regenerated experiments, manuscript, and cited primary sources on 2026-08-12. Resolved issues have been removed; every section below still requires a decision or additional work. Items such as manuscript placeholders, repository visibility, and release metadata can intentionally remain unchanged while the project is still under development.

For each issue, select one decision:

- [ ] Fix
- [ ] Keep as-is
- [ ] Revisit later

Use the **Notes/decision** field to record constraints or the preferred implementation before work begins.

---

## P1 — Public repository accessibility

**Review severity:** BLOCKER at submission time  
**Estimated effort:** Small; requires GitHub access  
**Relevant files:** `paper.tex`, repository settings

**Problem:** The GitHub URL listed in the manuscript is not publicly accessible. This prevents anonymous reviewers from cloning the repository, but it does not need to be changed while the project is private and under development.

**Selected implementation:**

1. Change the GitHub repository visibility to public.
2. Verify the clone command from a logged-out environment:

   ```bash
   git clone https://github.com/Eleftherk/SecBench.git
   ```

3. Check that all files intended for publication are present.
4. Remove or document material that cannot be made public.
5. Update manuscript metadata C2 and C7 if the URL changes.

**Acceptance check:** An anonymous clean clone succeeds and all manuscript repository links resolve.

**Decision:**

- [ ] Fix
- [ ] Keep as-is
- [ + ] Revisit later

**Notes/decision:**

---

## P2 — Immutable v1.0.0 research release

**Review severity:** MAJOR/BLOCKER at submission time  
**Estimated effort:** Small–medium  
**Relevant files:** `paper.tex`, `CITATION.cff`, proposed `CHANGELOG.md`, repository releases

**Current status:** The package and manuscript now consistently use `1.0.0`, and `CITATION.cff` supplies machine-readable citation metadata. The repository still has no corresponding tag, GitHub release, archival identifier, or final release notes. A final release should be created only when the code and results are ready to be frozen.

**Remaining work:**

1. Replace the provisional one-name author entry in `CITATION.cff` with the final author metadata when the manuscript author list is known.
2. Add concise release notes or `CHANGELOG.md`.
3. Run the final selected tests and reproduction workflow from a clean worktree.
4. Create an annotated `v1.0.0` tag and GitHub release.
5. Optionally archive the release on Zenodo or another persistent repository.
6. Replace manuscript C2 with an immutable release, commit, or DOI link.

**Acceptance check:** `v1.0.0` identifies exactly one tested version of the code, examples, and results.

**Decision:**

- [ ] Fix
- [ ] Keep as-is
- [ + ] Revisit later

**Notes/decision:**

---


## P3 — Manuscript placeholders and unfinished template content

**Review severity:** BLOCKER at submission time  
**Estimated effort:** Small  
**Relevant file:** `paper.tex`

**Current status:** The revised experiment data and GUI figures are present, and the manuscript has been compiled successfully outside this workspace. The acknowledgement text and metadata C3 license have been completed. Submission placeholders still remain: `A. Author`, placeholder affiliation/corresponding-author data, the sample-snippet TODO, and an empty “Current executable software version” section.

**Possible fix:**

1. Replace the author, affiliation, and corresponding-author placeholders.
2. Remove the sample-snippet TODO or replace it with final material.
3. Complete or remove the empty executable-version section after checking journal guidance.
4. Perform a final PDF inspection after these edits for table overflow, figure readability, and float placement.

**Acceptance check:** No accidental placeholder, TODO, empty mandatory section, or template instruction remains in the submission version.

**Decision:**

- [ ] Fix
- [ ] Keep as-is
- [ + ] Revisit later

**Notes/decision:**

---


## C4 — Security model and container hardening

**Review severity:** MAJOR  
**Estimated effort:** Small  
**Relevant files:** `README.md`, `paper.tex`

**Current status:** The README distinguishes standard Docker (`runc`) from the hardened gVisor (`runsc`) path and directs untrusted workloads to gVisor. No implementation change is needed for this review item. The remaining issue is manuscript precision: the title and abstract use “safe” broadly; the introduction says gVisor “solve[s]” the security gap; the architecture section attributes “safe multi-tenant workload isolation” to a component that supports both `runc` and `runsc`; and the script-mode description can be read as treating host, `runc`, and `runsc` execution as equally secure.

**Remaining revision for the current submission:** Manuscript wording only; do not add new isolation features now.

1. Reserve “hardened,” “sandboxed,” and untrusted-code wording for the gVisor (`runsc`) path.
2. Describe `runc` as standard container isolation and resource control, without presenting it as the untrusted-code boundary.
3. Replace absolute claims such as “solves this security gap” and “safe execution” with precise wording about reducing exposure through gVisor's additional user-space-kernel boundary.
4. Add one concise limitation: sandboxing reduces risk but does not make arbitrary code risk-free.
5. Keep optional hardening features—network restrictions, non-root execution, capability reduction, read-only filesystems, and controlled writable mounts—as future work rather than expanding the implementation now.

**Acceptance check:** The manuscript does not attribute gVisor's security boundary to ordinary Docker and does not claim absolute safety.

**Decision:**

- [ x ] Fix
- [ ] Keep as-is
- [ ] Revisit later

**Notes/decision:**

---


## T2 — Test coverage for remaining central claims

**Review severity:** MAJOR  
**Estimated effort:** Large  
**Relevant files:** `tests/`, `.github/workflows/tests.yml`

**Current status:** The complete 91-test suite passes locally with registered `runsc` release 20260714.0. It covers host command and script execution, explicit rejection of host setup scripts, managed scripts under Docker and gVisor, container commands with and without setup under both runtimes, and the unified `benchmark_targets()` API with PID-only, container-only, and combined targets. Coverage also verifies cgroup-v2 CPU-time and memory/swap naming, dynamic rootless cgroup discovery, explicit cgroup-health failures, Docker-free construction, compatible aggregation, PID/container overlap rejection, conditional target fields, CSV round-tripping, GUI discovery, observer-run validation, paper-data verification, termination of a launched parent/child/grandchild process tree after a host-workload timeout, validation of container-only arguments and setup paths, rejection of unsupported pre-3.9 secure Python images before Docker access, generation of Python 3.9 helper stages for Node.js and R, unique generated analysis IDs, invalid-ID rejection, existing-output collision rejection, host command metadata export, dynamic block-device CSV alignment, and compatibility with both current and archived result layouts. Real Docker builds and runtime checks also succeeded for Node.js 20 and R 4.5.2 with the `python:3.9-bookworm` helper and NumPy 1.26.4. The current package builds successfully, includes both Docker templates, installs with all pinned dependencies in a clean Python 3.11 environment, and exposes the new analysis-ID behavior from the installed wheel.

**Newly identified CI gap:** GitHub Actions runs `test_secbench.py`, `test_amqp_integration.py`, and `test_docker.py`, but it does not run `test_target_metrics.py` or `test_observer_experiments.py`. Therefore, several important corrected metric and experiment-validation tests are local-only at present.

**Remaining gaps:**

1. Add `test_target_metrics.py` and `test_observer_experiments.py` to CI.
2. Add Node.js and R workflow coverage.
3. Make representative README snippets executable in CI.
4. Test GUI startup and representative callback behavior.

**Acceptance check:** Every major advertised feature has at least one meaningful automated test, and host-only tests can run without a Docker socket.

**Decision:**

- [ ] Fix
- [ ] Keep as-is
- [ x ] Revisit later

**Notes/decision:**

---


## T3 — Remaining dependency and release reproducibility

**Review severity:** MAJOR/MINOR  
**Estimated effort:** Small–medium  
**Relevant files:** `pyproject.toml`, requirements files, experiment scripts

**Current status:** The canonical observer experiment pins the worker, Prometheus, cAdvisor, and node-exporter images by digest. Each replicate records configured image references, resolved digests, Python, psutil, Docker SDK, Docker Engine, kernel, hardware, sampling, duration, warm-up, and replicate metadata. All direct package dependencies are fixed to exact versions consistently in `pyproject.toml` and the root `requirements.txt`; the separate secure-container requirements and Example 1 workload requirements are also exactly pinned. NumPy is fixed to `1.26.4`, so the declared minimum is Python 3.9 because that NumPy release does not support Python 3.8.

**Remaining problem:** Transitive Python dependencies are not captured in a complete lock file, so exact resolution can still vary. The canonical `test_prometheus` workflow is pinned, but older scripts under `observer_effect_validation/` still use mutable `latest` image tags and could be mistaken for the paper-reproduction workflow. The regenerated metadata also records a dirty worktree, so the final release must connect the dataset to an exact reproducible source state.

**Possible fix:**

1. Add a complete transitive lock file for the paper-reproduction environment.
2. Clearly label, pin, or remove the legacy `observer_effect_validation/` runners that use mutable tags.
3. Archive the final clean commit or the exact source diff associated with the dataset.
4. Add Python 3.9 to CI because it is now the declared minimum; CI currently starts at Python 3.10.
5. Add an automated dependency or reproducibility check.

**Acceptance check:** The canonical research experiment can be reconstructed from an immutable source state and pinned software/image inputs.

**Decision:**

- [ ] Fix
- [ ] Keep as-is
- [ x ] Revisit later

**Notes/decision:**

---

## T4 — Large implementation modules and broad exception handling

**Review severity:** MINOR  
**Estimated effort:** Large  
**Relevant files:** `secbench/secbench.py`, `secbench/utils/docker_manager.py`

**Current status:** `SecBench` still combines execution, monitoring, statistics, plotting, CSV, AMQP, GPU, and operational-mode responsibilities. Container startup now has explicit Docker-availability and cgroup-telemetry exceptions, but the measurement loops and other paths still contain numerous broad or silent exception handlers.

**Possible fix:**

1. Extract process, system, container, and GPU collectors.
2. Separate host and container runners.
3. Extract CSV and AMQP exporters.
4. Isolate statistics and plotting.
5. Introduce typed result and configuration objects.
6. Replace broad exception suppression with structured collector errors.
7. Preserve behaviour with tests before moving code.

**Acceptance check:** Major responsibilities have isolated interfaces, and failures identify the responsible component.

**Decision:**

- [ ] Fix
- [ ] Keep as-is
- [ x ] Revisit later

**Notes/decision:**

---

## W1 — Promotional or overly absolute wording

**Review severity:** MINOR  
**Estimated effort:** Small  
**Relevant file:** `paper.tex`

**Current status:** The unsupported promotional wording in the Impact section—such as “critical gatekeeper,” “massive behavioral datasets,” and “extensively deployed”—has been removed. The revised RAISE, ECO-READY, malware-profiling, and user-workflow paragraphs now describe the projects and SecBench's role more accurately.

**Remaining problem:** Promotional or absolute wording still appears elsewhere in the manuscript. Examples include repeated “seamlessly” and “rigorously,” “solve this security gap,” “the only framework,” “severe performance penalties,” “safe multi-tenant workload isolation,” and frequent emphasis words such as “Crucially.” The measured efficiency conclusion in the observer-effect section is bounded to the evaluated host and workload and should not be weakened merely because it reports SecBench as superior under those tested conditions.

**Possible fix:** Replace them with neutral descriptions tied to measured observations.

**Acceptance check:** Claims use restrained technical language and do not rely on intensifiers.

**Decision:**

- [ ] Fix
- [ ] Keep as-is
- [ x ] Revisit later

**Notes/decision:**

---

## W4 — Bibliography specificity

**Review severity:** MINOR  
**Estimated effort:** Small–medium  
**Relevant file:** `paper.tex`

**Current status:** The sampling-interval revision added directly relevant primary references for Prometheus sub-second configuration, the pinned cAdvisor housekeeping options, Netdata's minimum chart-update interval, and Datadog's check interval. The Impact section now cites the official CORDIS reporting/results pages for RAISE and the official CORDIS fact sheet for ECO-READY. Those sampling and project-description citations no longer belong to W4.

**Remaining problem:** Several broader security, telemetry-capability, and GPU-integration claims still cite product homepages or repositories rather than documentation pages that directly support the sentence or comparison-table cell. The generic gVisor homepage is also not sufficient for the sandbox-boundary limitations required by C4.

**Candidate primary sources found; do not replace bibliography entries until approved:**

1. Prometheus Node Exporter guide for hardware/kernel metrics and pull scraping: `https://prometheus.io/docs/guides/node-exporter/`.
2. gVisor security architecture and limitations: `https://gvisor.dev/docs/architecture_guide/intro/`.
3. Docker Engine security documentation for namespaces, cgroups, daemon exposure, capabilities, and the limitations of default isolation: `https://docs.docker.com/engine/security/`.
4. Netdata NVIDIA GPU collector documentation: `https://learn.netdata.cloud/docs/collecting-metrics/collectors/hardware-and-sensors/nvidia-gpu`.
5. Datadog NVML integration documentation, which explicitly states that the check must be installed separately: `https://docs.datadoghq.com/integrations/nvml/`.
6. Sysdig metrics documentation for host/container/process metrics and their syscall/agent sources: `https://docs.sysdig.com/en/sysdig-monitor/metrics/`.

**Selected workflow:**

1. Map each remaining manuscript claim and comparison-table cell to one of these sources or another primary/versioned source.
2. Show the proposed claim-to-source replacements to the author before editing `paper.tex`.
3. Include product/software versions and access dates where appropriate.
4. Place each citation immediately after the claim it supports.

**Acceptance check:** Non-obvious factual and comparative claims have directly relevant sources, and no W4 bibliography replacement is made before author review.

**Decision:**

- [ ] Fix
- [ ] Keep as-is
- [ ] Revisit later

**Notes/decision:**

---
