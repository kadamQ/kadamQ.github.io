# Big Data Topic Pages Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Publish navigable topic pages and complete the missing Spark practice material.

**Architecture:** Keep buildless HTML/CSS/JavaScript on GitHub Pages. Extract existing sections without discarding content; use common course navigation and stable root-relative links. The original lesson routes become overview pages with legacy hash forwarding.

**Tech Stack:** HTML, CSS, vanilla JavaScript; Python and pinned PySpark 4.3.0 labs.

**Spec:** `docs/superpowers/specs/2026-12-01-bigdata-topics-design.md`

## Global Constraints

- English teaching material; Hungarian progress reports.
- Preserve existing style, lab paths, examples and old lesson fragments.
- No week-based main navigation; no mandatory Hive/Tez cluster setup.
- Keep code, expected results and prose aligned.

## Review Focus

- Old bookmarked fragments resolve to the right new topic.
- Download/code-copy paths still work after moving sections.
- Mobile navigation does not obscure the lesson or overflow the screen.
- Generated streaming examples terminate and release the query/session.
- Batch results exclude missing durations and agree between DataFrame/SQL/RDD calculations.

### Task 1: Topic structure and navigation

**Files:** `bigdata/index.html`, `bigdata/hadoop/index.html`, `bigdata/spark/index.html`, new topic subdirectories, `assets/course.css`, `assets/course.js`, `tools/validate_site.py`.

- [x] Snapshot original section IDs and verify planned topic routes are absent.
- [x] Extract existing sections into the defined routes, rewrite local links, and preserve every old ID through forwarding.
- [x] Build topic overview pages, grouped navigation, breadcrumbs and previous/next links using the existing style.
- [x] Run internal-link/fragment checks and inspect representative pages in a browser.

### Task 2: Missing Spark exercises

**Files:** new analysis and streaming Python examples plus tests under `bigdata/spark/lab/`; new sections on the analysis, performance and Structured Streaming pages.

- [x] Write and run checks for hand-calculated analysis results and two-batch streaming state before implementing the extensions.
- [x] Implement the runnable examples, document commands and expected behavior, and integrate explanatory sections.
- [x] Execute the existing and new Spark checks and a bounded real streaming run.
- [x] Refresh the lab download archive from the verified files.

### Task 3: Review and publish

**Files:** completed site, lab archive and deployment workflow only if needed.

- [x] Independently review content coverage, link preservation and code/prose agreement.
- [x] Check all generated page links and JavaScript syntax; verify mobile and desktop presentation.
- [ ] Commit and update the existing repository without overwriting concurrent changes; observe the GitHub Pages deployment.

## Verification record

- Fourteen topic pages plus three overviews; all 26 original lesson sections retained.
- Link validation: 18 HTML pages, 723 local destinations, 38 legacy bookmark mappings.
- Real Spark: 12 integration tests passed; generated rate-source demo exited successfully.
- Both interactive `--pause` programs release on Enter under the documented Unix/WSL runtime.
- Desktop and 390/768-pixel iframe viewports checked; no horizontal page overflow.
- Fresh independent review found one omitted legacy fragment, corrected and rechecked; no unresolved findings.
