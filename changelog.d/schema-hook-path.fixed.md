Fixed the embedded-schema sync/check targets and the pre-commit hook
file filter to follow values.schema.json to its new home in the config
command package; local commits were failing the schema gate after the
CLI reorganization moved the embedded directory.
