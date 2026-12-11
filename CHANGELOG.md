# Changelog

All notable changes to this project are documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## Unreleased

### Fixed

- A table can be migrated again after its plan is cancelled, fails or is archived. Before, the old pipeline kept blocking its source, and creating a new pipeline for the same table failed with "Pipeline already exists". Archiving a completed plan now archives its pipelines in the engine.
- Deleting a plan, or removing a table from a plan, now removes completed pipelines from the engine. Before, the plan was deleted but its completed pipeline stayed behind and blocked the table.

## [0.1.1] - 2026-11-22

### Added

- The documentation is published as a website on GitHub Pages, at https://awslabs.github.io/migration-assistant-for-apache-iceberg/. It has a landing page that links to each guide, and it is rebuilt from each release.

### Changed

- The deployment guide's sections are renumbered 1–18, with numbered subsections, and its cross-references are updated to match. Links to deployment guide sections by number now point to different sections.
- The technical design's "Concurrent status updates" section is numbered 8 and listed in its contents.

## [0.1.0] - 2026-11-18

Initial release.

[0.1.1]: https://github.com/awslabs/migration-assistant-for-apache-iceberg/releases/tag/v0.1.1
[0.1.0]: https://github.com/awslabs/migration-assistant-for-apache-iceberg/releases/tag/v0.1.0
