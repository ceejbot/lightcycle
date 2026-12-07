//! Routing goldens.
//!
//! Clients that share a ring must agree on where every key lives, so these answers are a
//! compatibility contract. A change to any of them reassigns keys for everyone using that
//! hasher. Make such a change on purpose, in a release whose changelog says so.

use lightcycle::hashes::ConsistentHasher;
use lightcycle::{ConsistentRing, HasId, HashRing, RendezvousRing};

#[derive(Debug)]
struct Node(String);

impl HasId for Node {
    fn id(&self) -> &str {
        &self.0
    }
}

const KEYS: [&str; 16] = [
    "user:123:profile",
    "trending:today",
    "config:global",
    "session:abc123",
    "popular:item:456",
    "nom nom nom",
    "",
    "a",
    "1",
    "key-0",
    "key-1",
    "key-2",
    "n1",
    "cache/eu-west/7",
    "ünïcödé",
    "0123456789abcdef0123456789abcdef",
];

fn owners<R>(ring: &R) -> String
where
    R: HashRing<Resource = Box<dyn HasId>>,
{
    let ids: Vec<&str> = KEYS
        .iter()
        .map(|key| ring.locate(key).expect("nonempty ring").id())
        .collect();
    ids.join(" ")
}

/// Twelve nodes at twenty replicas: `n1` and `n11` are IDs whose replica keys would alias
/// if the ID and the replica index ever ran together.
fn consistent_owners<H: ConsistentHasher>() -> String {
    let mut ring = ConsistentRing::new_with_hasher_and_replicas(H::new(), 20);
    for i in 0..12 {
        ring.add(Box::new(Node(format!("n{i}"))));
    }
    owners(&ring)
}

fn rendezvous_owners<H: ConsistentHasher>() -> String {
    let mut ring = RendezvousRing::new_with_hasher(H::new());
    for (i, weight) in [1.0, 2.0, 4.0, 0.5, 1.0, 3.0].into_iter().enumerate() {
        ring.add_weighted(Box::new(Node(format!("n{i}"))), weight)
            .expect("valid weight");
    }
    owners(&ring)
}

macro_rules! routing_golden {
    ($test:ident, $feature:literal, $hasher:ident,consistent: $consistent:literal,rendezvous: $rendezvous:literal) => {
        #[test]
        #[cfg(feature = $feature)]
        fn $test() {
            use lightcycle::hashes::$hasher;
            assert_eq!(
                (consistent_owners::<$hasher>(), rendezvous_owners::<$hasher>()),
                ($consistent.to_string(), $rendezvous.to_string())
            );
        }
    };
}

routing_golden!(
    murmur3_routing, "hash-murmur3", Murmur3Hasher,
    consistent: "n6 n10 n10 n6 n7 n11 n10 n3 n0 n7 n2 n10 n0 n1 n11 n0",
    rendezvous: "n2 n1 n0 n2 n2 n4 n2 n2 n5 n2 n2 n2 n5 n1 n2 n2"
);

routing_golden!(
    xxhash_routing, "hash-xxhash", XXHasher,
    consistent: "n7 n4 n6 n11 n4 n2 n10 n8 n0 n8 n10 n0 n3 n5 n11 n1",
    rendezvous: "n2 n0 n2 n5 n0 n5 n1 n1 n2 n2 n5 n3 n0 n4 n5 n0"
);

routing_golden!(
    rapidhash_fast_routing, "hash-rapidhash", RapidHashFastHasher,
    consistent: "n4 n1 n2 n2 n9 n2 n6 n0 n6 n0 n1 n8 n7 n4 n1 n5",
    rendezvous: "n1 n5 n2 n2 n0 n5 n1 n5 n0 n1 n5 n4 n1 n4 n2 n4"
);

routing_golden!(
    rapidhash_quality_routing, "hash-rapidhash", RapidHashQualityHasher,
    consistent: "n1 n10 n6 n9 n11 n7 n2 n11 n6 n6 n3 n11 n8 n6 n8 n8",
    rendezvous: "n3 n1 n1 n4 n4 n2 n1 n3 n2 n5 n3 n1 n5 n0 n5 n3"
);

routing_golden!(
    metrohash_routing, "hash-metrohash", MetroHasher,
    consistent: "n8 n4 n1 n4 n11 n4 n5 n6 n4 n4 n4 n8 n6 n10 n9 n7",
    rendezvous: "n2 n2 n4 n5 n5 n2 n2 n3 n2 n1 n0 n0 n0 n2 n5 n1"
);

routing_golden!(
    blake3_routing, "hash-blake3", Blake3Hasher,
    consistent: "n4 n8 n7 n5 n8 n2 n2 n1 n3 n7 n8 n3 n6 n10 n8 n5",
    rendezvous: "n5 n1 n5 n2 n0 n2 n2 n0 n2 n2 n1 n1 n5 n0 n5 n0"
);
