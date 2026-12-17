// Package broadcast provides bounded, ephemeral event publication and exact-channel
// fanout contracts. Submission success does not imply subscriber delivery or
// persistence. Publishers must honor context cancellation; no operation retries
// an event automatically. Each public received event owns its mutable Data.
package broadcast
