# docs/

**Purpose:** project documentation used for the report and the demo.

| File | Content |
|---|---|
| `architecture.md` | Services, data flow, layers and bucket prefixes, MongoDB collections and indexes, quality gate, the daily run (sequence, fallback, failure/retry, idempotency), design decisions |
| `questions.md` | The 8 analytical questions for Option 4 (frozen), the common measures CM1–CM3, and where each one is answered |
| `metrics.md` | Metric definitions (numerator, denominator, filters) and common rules R1–R6 |
| `data_dictionary.md` | CFPB fields, types, curated / MongoDB names, retired columns, lineage fields |
| `performance.md` | Measured timings of each step (first load and incremental run, laptop, local mode) and the index evidence (index vs. forced collection scan) |
| `brief_coverage.md` | Every requirement of the course brief → where it is in the project → status (Done / Done differently / Not done / Document still to write), the optional enrichment, and the extra work by the team. Generated from `dashboard/brief_coverage.json`; also shown on the dashboard page "Project scope" |
| `test_evidence.md` | Test levels and where each requirement of brief section 14 is covered, the quality-gate test (passing, and failing when the gate is loosened), defects found and corrected, the 400 px / 1440 px dashboard check, final test results |
| `demo_script.md` | 10-minute live demo, step by step, with a plan B |
| `demo.html` | Slides for the class presentation: animated architecture, Docker and daily-run diagrams, the numbers through the layers and the 8 answers (one self-contained page, works offline; arrow keys to step) |
| `project_guide.html` | Study guide for presenting and defending the project (one self-contained page: open it in a browser, works offline) |
| `work_plan_malak.md`, `work_plan_zahraa.md` | Per-person work plan: tasks, ownership, hand-offs |
| `contribution_log_malak.md`, `contribution_log_zahraa.md` | Per-person dated log of work |
