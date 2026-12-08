# Changelog

Clients that share a ring must agree on where every key lives. When a release lists a routing change, upgrade those clients together, and plan to migrate persistent shards or repopulate caches.

## 0.2.0

### Routing changes

- `ConsistentRing` lookups above the highest replica wrap to the lowest replica. They used to go to the owner of the highest replica.
- `ConsistentRing` replica positions hash `id:index`. They used to hash the ID and the index run together, so `cache-1` replica 10 and `cache-11` replica 0 shared a position. This reassigns keys throughout the ring, not only at wraparound.
- `RendezvousRing` hashes the key once and each node ID once, then mixes the two hashes for each node. It used to hash the key and the node ID run together, once per node, so key `ab` on node `c` and key `a` on node `bc` hashed the same bytes. This reassigns keys throughout the ring.

### Breaking API changes

- `HashRing::add_weighted` returns `Result<(), LightCycleError>`. Every ring rejects a weight that is not finite and positive, including `ConsistentRing`, which otherwise ignores weights.
- `LightCycleError` has a new variant, `InvalidWeight`, and is now `#[non_exhaustive]`: a `match` on it needs a wildcard arm, and later variants will not be breaking changes.
- `ConsistentRing::new_with_replica_count` and `ConsistentRing::new_with_hasher_and_replicas` panic when the replica count is zero.

### Performance

- `ConsistentRing` keeps replica positions in a sorted array instead of a tree, and a lookup no longer fetches the resource by ID from a map. Measured with murmur3 at 100 replicas, a lookup is roughly 5 times faster, and a replica takes 12 bytes where it took a tree entry plus its own copy of the resource ID. Routing is unchanged by this. Adding or removing a resource now costs a pass over the ring: building a ring is as fast as before up to a few hundred resources, and slower beyond that (about 3 times slower at 5,000 resources).
- `RendezvousRing` lookups hash one string instead of one per node, and take a logarithm only for the nodes that could win. Measured with murmur3, a lookup is roughly 3 times faster on a 3-node ring, 7 times at 10 nodes and 13 times at 100.

### Fixed

- Two `ConsistentRing` replicas at the same position no longer overwrite each other, and removing one resource no longer removes the other's replica. A tie goes to the lowest resource ID, whatever the insertion order.
- `RendezvousRing` rejects a weight that is not finite and positive, in both `add_weighted` and `update_weight`, and leaves the ring unchanged.
- `RendezvousRing` placement depends only on the ratios between weights, not their scale. Weights around 0.001 and below, or around 1e15 and above, used to make nodes tie, and a tie went to the earliest-added node: two nodes with equal weights of 0.001 split keys 61/39. Rings with such weights will see keys move to where the weights say they belong.
