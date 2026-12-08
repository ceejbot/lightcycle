# LightCycle

Rust implementations of the consistent hash ring and rendezvous hash data structures, with a shared API intended to support use in making nicely-distributed clusters of things. Common use cases include distributing items among caches that might appear and disappear, while handling redistribution, or directing sticky sessions at the hosts that should handle them.

Rendezvous hashing is a more general yet simpler-to-implement variation of consistent hashing, so you should probably use that most of the time. Both data structures are handy to have around.

You may feel free to call these data structures by their more fun names of `LightCycle` and `Recognizer`, or you can be boring and call them `ConsistentRing` and `RendezvousRing`.

I haven't used these in production workloads (yet?), but they are well-tested and have reasonable performance, because that's part of the fun. The crate has very few dependencies: just `thiserror` and whatever hash algorithm you've chosen to use. (The default of murmur3 is generally good enough for most use cases.)

## Examples

### Using ConsistentRing (LightCycle)

```rust
use lightcycle::{HasId, ConsistentRing, HashRing};
// Or use the preferred name: use lightcycle::{HasId, LightCycle, HashRing};

#[derive(Debug, Clone)]
struct RedisCacheShard {
    uri: String,
    // In a real implementation you'd have a redis::Client here
}

impl RedisCacheShard {
    fn new(host: &str, port: u16, db: u8) -> Self {
        let uri = format!("redis://{}:{}/{}", host, port, db);
        Self { uri }
    }
}

impl HasId for RedisCacheShard {
    fn id(&self) -> &str {
        // We use the redis URI as a unique id for each shard
        &self.uri
    }
}

fn distribute_to_shards(shards: Vec<RedisCacheShard>) {
    // Create a consistent hash ring with custom replica count
    let mut ring = ConsistentRing::new_with_replica_count(5);

    // Add each cache shard to the ring
    for cache in shards {
        ring.add(Box::new(cache));
    }

    // Find the right shard for some data
    let key = "user:12345:session";
    if let Some(shard) = ring.locate(key) {
        println!("Key '{}' should be stored on shard: {}", key, shard.id());
        // In real code: shard.client.set(key, data)?;
    }
}
```

### Using RendezvousRing (Recognizer) with Weighted Nodes

```rust
use lightcycle::{HasId, RendezvousRing, HashRing};
// Or use the preferred name: use lightcycle::{HasId, Recognizer, HashRing};

#[derive(Debug, Clone)]
struct CacheNode {
    name: String,
    capacity_gb: f64,
}

impl HasId for CacheNode {
    fn id(&self) -> &str {
        &self.name
    }
}

fn weighted_distribution() {
    let mut ring = RendezvousRing::new();

    // Add cache nodes with different capacities
    let small = CacheNode { name: "cache-small".into(), capacity_gb: 8.0 };
    let large = CacheNode { name: "cache-large".into(), capacity_gb: 64.0 };

    // Weight by capacity - larger cache gets proportionally more keys
    ring.add_weighted(Box::new(small.clone()), 8.0).expect("positive capacity");
    ring.add_weighted(Box::new(large.clone()), 64.0).expect("positive capacity");

    // Keys will be distributed proportional to weights
    for key in ["session:1", "session:2", "session:3"] {
        if let Some(node) = ring.locate(key) {
            println!("{} -> {}", key, node.id());
        }
    }
}
```

## Choosing Between ConsistentRing and RendezvousRing

Use rendezvous hashing when:

- You're at all uncertain about which to pick
- You want a weighted distribution based on resource capacity
- You have fewer resources (< 100) where O(n) lookup is acceptable
- Memory efficiency is important (no replica storage needed)
- You want the simplest possible implementation

Use the consistent hash ring when:

- You need the traditional consistent hashing algorithm
- You have many resources (100+) and need O(log n) lookup time
- Memory usage is not a primary concern
- You need fine control over replica placement

## API

### Common Interface (HashRing trait)

Both ring types implement the `HashRing` trait:

```rust
// Create a ring
let mut ring = RendezvousRing::new();  // or ConsistentRing::new()

// Add resources
ring.add(Box::new(resource.clone()));

// Add with weight (RendezvousRing uses it; ConsistentRing checks it, then ignores it)
ring.add_weighted(Box::new(resource.clone()), weight)?;

// Find resource for a key
let found = ring.locate("some-key");

// Updating and removing take a boxed resource and match it by ID
let boxed: Box<dyn HasId> = Box::new(resource);

// Update weight (RendezvousRing only, ConsistentRing returns an error)
ring.update_weight(&boxed, new_weight)?;

// Remove a resource
ring.remove(&boxed);
```

### ConsistentRing Specific

Each replica sits at the hash of `id:index`. A key belongs to the first replica at or after its own hash, and a key past the highest replica wraps to the lowest.

```rust
// Create with custom replica count (default is 4; zero panics)
let mut ring = ConsistentRing::new_with_replica_count(100);

// Remove by ID and get the resource back
let removed = ring.remove("cache-1").expect("cache-1 is in the ring");
```

`ConsistentRing` has its own `remove`, which takes an ID and returns the resource. It shadows the trait method of the same name, so on a `ConsistentRing` you reach the trait's version as `HashRing::remove(&mut ring, &boxed)`. Code that is generic over `HashRing` is unaffected.

### RendezvousRing Specific

Weights must be finite and greater than zero. Only the ratios between them matter, not their scale. `add_weighted` and `update_weight` return `LightCycleError::InvalidWeight` for anything else and leave the ring unchanged. To take a node out of rotation, remove it instead of assigning zero weight.

```rust
// Get current weight of a resource
let weight = ring.get_weight(&resource);

// List all resources with their weights
let weighted_resources = ring.resources_with_weights();
```

### Hash Functions

The murmur3 hash, as implemented in the [murmurs crate](https://github.com/owengombas/murmurs) is the default hash function in use. It's a fast non-cryptographic hash, which is the category of hash algorithm ideal for this use case. Other algorithms are provided as crate features:

**Hash Function Performance (rendezvous hashing):**
- `murmur3`: Best overall (51ns/op, excellent distribution), default feature
- `xxhash`: Fastest (40ns/op, good distribution), `features = ["hash-xxhash"]`
- `rapidhash-fast`: Fast with excellent weighted accuracy (66ns/op, 98.2%), `features = ["hash-rapidhash"]`
- `rapidhash-quality`: Best weighted accuracy (75ns/op, 99.0%), `features = ["hash-rapidhash"]`
- `metrohash`: High-quality distribution (67ns/op), `features = ["hash-metrohash"]`
- `blake3`: Cryptographic option (978ns/op), `features = ["hash-blake3"]`

Remember to disable default features to turn off murmur3:

```toml
[dependencies]
# Default uses murmur3 (best overall performance)
lightcycle = "0.2"

# Use xxhash for maximum speed
lightcycle = { version = "0.2", default-features = false, features = ["hash-xxhash"] }

# Other options: hash-metrohash, hash-rapidhash, hash-blake3
```

## Routing compatibility

Clients that share a ring must agree on where every key lives. Routing depends on the crate version and on the hash function, so run the same of both everywhere. [CHANGELOG.md](CHANGELOG.md) lists every release that changes routing; upgrade clients together across one of those, and plan to migrate persistent shards or repopulate caches.

## Performance

Based on benchmarks with 10 nodes and 10,000 lookups:

- **RendezvousRing**: ~500μs (50ns per lookup)
- **ConsistentRing**: ~1ms (100ns per lookup)
- **Memory**: RendezvousRing uses ~100x less memory (no replica storage)

## Documentation

Run `cargo doc --open` for detailed API documentation.

## LICENSE

This code is licensed via [the Parity Public License.](https://paritylicense.com) This license requires people who build on top of this source code to share their work with the community, too. This means if you hack on it for work, you have to make your work repo public somehow. I mean, have fun. See the license text for details.
