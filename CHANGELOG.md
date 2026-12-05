# Changelog

All notable changes to `multi-split-mapred-job` are documented in this file.

## [Unreleased]

### Fixed
- Align `ArchivalTagMapper` generic signature (`Mapper<Text, Text, Text, Text>`) with `KeyValueTextInputFormat` configured in `AnonymizationPipelineDriver` to prevent runtime `ClassCastException` in Job 2.
- Pass a non-null `Scan` from `SchemaUtility.buildRawScan()` into `TableMapReduceUtil.initTableMapperJob` instead of `null` to prevent `NullPointerException` during Job 1 initialization.
- Fix `ArchivalTagReducer.classifyRetentionTag` to classify all leading 4-digit years before `2020` (including pre-2010 dates) as `RET_GROUP_A_LONG_TERM`, and guard empty `values` iterables.
- Remove duplicate `TableMapReduceUtil` import and dead conditional return in `AnonymizationPipelineDriver`.

### Added
- Add JUnit 5 unit test suite covering `SchemaUtility`, `PHIAnonymizationMapper`, `PHIAnonymizationReducer`, `ArchivalTagMapper`, `ArchivalTagReducer`, and `AnonymizationPipelineDriver` job configuration.
- Configure `project.build.sourceEncoding`, `<maven.compiler.release>11</maven.compiler.release>`, `maven-compiler-plugin`, and `maven-surefire-plugin` in `pom.xml`.
- Enable test execution in `.github/workflows/build.yml` (`mvn -B test package`) and add least-privilege `contents: read` workflow permission.
