// Package client is the official Go SDK for the bouine admin API.
// It provides typed methods for every admin endpoint so callers don't
// need to construct HTTP requests manually.
//
// The SDK and the Cobra CLI share the same wire types (pkg/api) and
// the same auth model (bearer token or mTLS).
//
// Stable — v2.0 surface.
//
// Config changes are applied by rolling the pod. A daemon started with
// experimental.config_reload also takes them without a restart, through
// Client.ConfigReload.
package client
