# ADR-0062: Changelog automation

- **Status**: Superseded by [ADR-0079](0079-changelog-promotion-release-prepare.md) (2026-12-02)
- **Date**: 2026-08-18

Automate changelog promotion as a post-release GitHub Actions PR. The
promotion PR never worked: the organization forbids Actions-created
pull requests, so each promote landed as an unmerged branch. ADR-0079
moved promotion into the release-prepare PR; ADR-0080 later moved
authoring to per-PR fragments. The mechanism is fully retired.
