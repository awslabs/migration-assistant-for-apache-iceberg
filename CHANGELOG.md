# Changelog

All notable changes to this project are documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## Unreleased

### Added

- `deploy.sh` accepts the optional `--source-buckets`, `--target-buckets` and `--source-accounts` arguments (comma-separated) and passes them as `SourceBucketNames`, `TargetBucketNames` and `SourceAccountIds` to the engine stack, and `SourceBucketNames` and `SourceAccountIds` to the agent stack. Without them the deploy behaves as before. A deploy that omits an option resets that stack parameter to empty, so the script warns when the existing stack has a value for it.
- A plan can set its own target database, target table prefix and, for Iceberg on S3 plans, target S3 path. Tables added to the plan use these values, so different plans can migrate to different destinations. For Iceberg on S3 plans the target database and target S3 path are required and the prefix is optional; the plan form cannot be submitted, and the API rejects the request, until they are valid. For S3 Tables plans all three are optional, and empty fields use the source database and no prefix. Tables added to the plan use the plan's values. When you edit the plan's target database or prefix, tables already in the plan move to the new values too, unless you changed that table's target by hand.
- For Iceberg on S3, a table is created at the plan's target S3 path plus the table name. If the target database does not exist, the pipeline creates it in the Glue catalog, with the target S3 path as its location. If the database cannot be created, the pipeline fails with the reason. The engine never creates a database without a location.

### Changed

- The target table prefix is now a plan field instead of the `APP_TARGET_PREFIX` setting, which is removed. There is no default prefix: Iceberg on S3 targets no longer get `ima__` unless the plan sets it.
- For Iceberg on S3, a pipeline fails with a detailed error if the source and target database are the same and the plan has no target table prefix. Plans that relied on the old `ima__` default must now set it on the plan. Existing Iceberg on S3 plans without a target database or S3 path also fail at submission until you set both.

### Fixed

- The generated S3 data-access policies for EMR (source read, target read and write), the managed S3 Tables migration role and the S3 event tracking role now grant access to the objects in the buckets. Before, the object ARN list left `/*` off the last bucket name, so with a single bucket in `SourceBucketNames` or `TargetBucketNames` the policy named only the bucket and `s3:GetObject`, `s3:PutObject` and `s3:DeleteObject` were never allowed. With several buckets, the last one in the list had no object access.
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
