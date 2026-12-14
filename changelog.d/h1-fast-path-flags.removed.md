Removed the retired experimental.h1_fast_path and
experimental.h1_fast_peer_path config keys (ADR-0069). Both have been
inert since the H1 fast path became the default path; configs that
still set either key now fail strict parsing with an unknown-field
error instead of loading with a startup warning. Drop the keys from
the config file to migrate.
