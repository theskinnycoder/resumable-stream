// Package resumablestream relays a stream of string chunks through a Redis-like
// pub/sub backend so a consumer can resume after a disconnect, or a second
// consumer can follow along with a stream already in progress.
//
// It targets long-lived, horizontally-scaled services — for example several
// replicas of a Kubernetes Deployment behind a round-robin Service. One replica
// becomes the producer and drains the stream to completion under the Manager's
// lifecycle, independent of whether the requesting client stays connected; any
// replica can resume by chunk index over the shared backend.
//
// In the common case where no resumption happens, a stream costs a single INCR
// and one SUBSCRIBE; nothing is published until a follower actually joins.
package resumablestream
