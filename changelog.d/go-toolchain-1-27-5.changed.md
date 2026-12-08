Go toolchain bumped from 1.27.4 to 1.27.5 (`go.mod`, `GO_VERSION` in the
ci/nightly/release workflows, `GO_VERSION_STAMP` in the prek hook config).
1.27.5 carries security fixes to `encoding/json`, `encoding/json/v2`,
`mime`, `mime/multipart`, and `net/http`, plus bug fixes to the runtime,
`crypto/tls`, `encoding/json`, `net`, `net/http`, and `time`. The
container build image is bumped separately by Dependabot.
