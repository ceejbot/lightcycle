//! The rendezvous hash data structure.
//!
//! The rendezvous hashing algorithm (also known as Highest Random Weight) gives each key a
//! pseudo-random value on every node and assigns the key to the node with the highest score,
//! where the score is `ln(value) / weight` for a value normalized to `[0, 1]`. The value comes
//! from mixing the key's hash with a hash of the node's ID, so a lookup hashes the key once
//! however many nodes there are. A node then wins a
//! share of keys proportional to its weight. This distributes the keys fairly by default while
//! allowing you to bias the distribution toward weighted nodes if you want. You might, for
//! example, have a node that has more memory capacity or a larger disk, and want to store more
//! items there. Only the ratios between weights matter, not their scale.
use crate::hashes::{ConsistentHasher, DefaultHasher};
use crate::{EndOfLine, HasId, HashRing, validate_weight};

/// Appended to a node ID before it is hashed. No UTF-8 string contains 0xFF, so a key never
/// hashes the same bytes as a node ID, and a key that happens to equal one scores like any other.
const NODE_ID_SUFFIX: u8 = 0xFF;

/// Turns a key's hash and a node's hash into the value that key scores on that node.
///
/// The XOR alone would not do: flipping one bit of the node hash would flip one bit of every
/// key's value. The rest is the splitmix64 finalizer, a bijection in which every input bit
/// reaches every output bit, so each node sees an unrelated ordering of the keys.
fn mix(key_hash: u64, node_hash: u64) -> u64 {
    let mut z = key_hash ^ node_hash;
    z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
    z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
    z ^ (z >> 31)
}

/// How far the cheap bound on a score is relaxed toward zero. It has to cover the rounding in
/// the bound and in the score, and any inexactness in `ln`, so that the bound never falls
/// below the score it stands in for. This is a few million times what those need.
const BOUND_SLACK: f64 = 1e-9;

/// A resource in the ring, with what a lookup needs kept beside it.
#[derive(Debug)]
struct Node {
    resource: Box<dyn HasId>,
    weight: f64,
    /// The hash of the resource's ID, computed once when the resource is added.
    hash: u64,
    /// Just under `1 / weight`, for [`Node::score_bound`]. Zero when that reciprocal is not a
    /// normal number, which makes the bound zero and so never rules the node out.
    bound_scale: f64,
}

impl Node {
    fn new(resource: Box<dyn HasId>, weight: f64, hash: u64) -> Self {
        let mut node = Self {
            resource,
            weight,
            hash,
            bound_scale: 0.0,
        };
        node.set_weight(weight);
        node
    }

    fn set_weight(&mut self, weight: f64) {
        let reciprocal = 1.0 / weight;
        self.weight = weight;
        self.bound_scale = if reciprocal.is_normal() {
            reciprocal * (1.0 - BOUND_SLACK)
        } else {
            0.0
        };
    }

    /// This node's value for a key, normalized to [0, 1].
    fn value(&self, key_hash: u64) -> f64 {
        mix(key_hash, self.hash) as f64 / u64::MAX as f64
    }

    /// Weighted rendezvous ranks nodes by value^(1/weight). We compare the logarithm of that
    /// instead. It ranks the same way, but the power underflows to 0.0 for small weights and
    /// rounds to 1.0 for large ones, and every node stuck at either end ties.
    fn score(&self, value: f64) -> f64 {
        value.ln() / self.weight
    }

    /// An upper bound on [`Node::score`] that costs a subtraction and a multiplication:
    /// `ln(v) <= v - 1` for every `v`. The two meet at `v = 1`, which is where winning values
    /// are, so the bound rules out nearly every node that cannot win.
    fn score_bound(&self, value: f64) -> f64 {
        (value - 1.0) * self.bound_scale
    }
}

/// Rings this small score every node. Taking a logarithm for each costs less than deciding
/// which ones to skip.
const SCORE_ALL_UP_TO: usize = 3;

/// How many nodes at the front of the ring are compared by bound without branching. Which of
/// the early nodes leads is close to a coin toss, and a mispredicted branch costs more than
/// the logarithm it would skip. Further along the lead changes rarely and a branch is cheaper.
/// Both thresholds were set by timing lookups on rings of 2 to 1,000 nodes.
const HEAD_LEN: usize = 64;

/// The node a key belongs to among `nodes`, with its score: the highest score wins, and a tie
/// goes to the earliest-added node. Every shortcut here and in `locate` returns exactly what
/// scoring every node in order would.
fn lead(nodes: &[Node], key_hash: u64) -> Option<(&Node, f64)> {
    if nodes.len() <= SCORE_ALL_UP_TO {
        return lead_by_score(nodes, key_hash, f64::NEG_INFINITY);
    }

    // Find the node with the highest bound, and the highest bound among the rest. This is
    // written as selects so that it compiles without branches.
    let mut leader = nodes.first()?;
    let mut leader_bound = f64::NEG_INFINITY;
    let mut rest_bound = f64::NEG_INFINITY;
    for node in nodes {
        let bound = node.score_bound(node.value(key_hash));
        let leads = bound > leader_bound;
        rest_bound = if leads { leader_bound } else { rest_bound.max(bound) };
        leader = if leads { node } else { leader };
        leader_bound = if leads { bound } else { leader_bound };
    }

    // If the leader's score is at least every other node's bound, no other score can beat it
    // and none earlier in the ring can tie it. That takes one logarithm. Otherwise the winner
    // is among the nodes whose bounds reach the leader's score.
    let leader_score = leader.score(leader.value(key_hash));
    if rest_bound <= leader_score {
        return Some((leader, leader_score));
    }
    lead_by_score(nodes, key_hash, leader_score)
}

/// Scores each node in order and keeps the highest, skipping nodes whose bound is below
/// `floor`. The answer is exact as long as some node scores at least `floor`: a skipped node
/// scores less than that, so it could neither win nor tie.
fn lead_by_score(nodes: &[Node], key_hash: u64, floor: f64) -> Option<(&Node, f64)> {
    // A score can be negative infinity (a value of zero), so the first node scored leads
    // without being compared.
    let mut best: Option<(&Node, f64)> = None;
    for node in nodes {
        let value = node.value(key_hash);
        if node.score_bound(value) < floor {
            continue;
        }
        let score = node.score(value);
        if best.is_none_or(|(_, best_score)| score > best_score) {
            best = Some((node, score));
        }
    }
    best
}

/// A rendezvous hash ring implementation with support for weighted nodes.
#[derive(Debug)]
pub struct RendezvousRing<H = DefaultHasher>
where
    H: ConsistentHasher,
{
    /// The resources, in the order they were added.
    nodes: Vec<Node>,
    /// The hash function to use for rendezvous hashing
    algorithm: H,
}

impl<H> Default for RendezvousRing<H>
where
    H: ConsistentHasher,
{
    fn default() -> Self {
        Self {
            nodes: Vec::new(),
            algorithm: H::new(),
        }
    }
}

impl<H> HashRing for RendezvousRing<H>
where
    H: ConsistentHasher,
{
    type Resource = Box<dyn HasId>;

    fn add(&mut self, item: Self::Resource) {
        // Default weight of 1.0 for unweighted adds
        self.insert_resource(item, 1.0);
    }

    fn remove(&mut self, resource: &Self::Resource) {
        let id = resource.id();
        self.nodes.retain(|node| node.resource.id() != id);
    }

    fn locate(&self, id: &str) -> Option<&Self::Resource> {
        // The only string hash in a lookup. Each node brings the hash it stored when added.
        let key_hash = self.algorithm.hash(id.as_bytes());

        let (head, tail) = self.nodes.split_at(self.nodes.len().min(HEAD_LEN));
        let (mut best, mut best_score) = lead(head, key_hash)?;

        // Past the head, a node rarely takes the lead, so a branch on its bound predicts well
        // and skips the logarithm nearly every time. Ties stay with the earlier-added node.
        for node in tail {
            let value = node.value(key_hash);
            if node.score_bound(value) <= best_score {
                continue;
            }
            let score = node.score(value);
            if score > best_score {
                best = node;
                best_score = score;
            }
        }

        Some(&best.resource)
    }

    fn resource_count(&self) -> usize {
        self.nodes.len()
    }

    fn len(&self) -> usize {
        // For rendezvous hashing, length equals resource count (no replicas).
        // This is the simplification over the consistent hash.
        self.nodes.len()
    }

    fn is_empty(&self) -> bool {
        self.nodes.is_empty()
    }

    fn add_weighted(&mut self, resource: Self::Resource, weight: f64) -> Result<(), EndOfLine> {
        validate_weight(weight)?;
        self.insert_resource(resource, weight);
        Ok(())
    }

    fn update_weight(&mut self, resource: &Self::Resource, weight: f64) -> Result<(), EndOfLine> {
        validate_weight(weight)?;
        let id = resource.id();

        for node in &mut self.nodes {
            if node.resource.id() == id {
                node.set_weight(weight);
                return Ok(());
            }
        }

        Err(EndOfLine::NotFound { id: id.to_string() })
    }
}

impl RendezvousRing {
    /// Create a new rendezvous hash ring with the default hash algorithm
    pub fn new() -> Self {
        Self::default()
    }
}

impl<H> RendezvousRing<H>
where
    H: ConsistentHasher,
{
    /// Create a new rendezvous hash ring with a specific algorithm
    pub fn new_with_hasher(hasher: H) -> Self {
        Self {
            nodes: Vec::new(),
            algorithm: hasher,
        }
    }

    fn insert_resource(&mut self, resource: Box<dyn HasId>, weight: f64) {
        let mut id_bytes = resource.id().as_bytes().to_vec();
        id_bytes.push(NODE_ID_SUFFIX);
        let hash = self.algorithm.hash(&id_bytes);

        self.nodes.retain(|node| node.resource.id() != resource.id());
        self.nodes.push(Node::new(resource, weight, hash));
    }

    /// Get the hash algorithm name for diagnostics
    pub fn hash_algorithm_name(&self) -> &'static str {
        self.algorithm.name()
    }

    /// Get a raw hash value for testing purposes
    pub fn hash_key(&self, key: &str) -> u64 {
        self.algorithm.hash(key.as_bytes())
    }

    /// Get the weight of a resource, if it exists
    pub fn get_weight(&self, resource: &dyn HasId) -> Option<f64> {
        let id = resource.id();
        self.nodes
            .iter()
            .find(|node| node.resource.id() == id)
            .map(|node| node.weight)
    }

    /// List all resources and their weights
    pub fn resources_with_weights(&self) -> Vec<(&dyn HasId, f64)> {
        self.nodes
            .iter()
            .map(|node| (node.resource.as_ref(), node.weight))
            .collect()
    }
}

#[cfg(test)]
mod tests {
    use std::sync::{Arc, LazyLock, Mutex};

    use super::*;

    /// Remembers every input it is asked to hash.
    #[derive(Clone, Default)]
    struct RecordingHasher(Arc<Mutex<Vec<Vec<u8>>>>);

    impl ConsistentHasher for RecordingHasher {
        fn new() -> Self {
            Self::default()
        }

        fn hash(&self, bytes: &[u8]) -> u64 {
            self.0.lock().expect("poisoned mutex").push(bytes.to_vec());
            1
        }

        fn name(&self) -> &'static str {
            "recording"
        }
    }

    #[derive(Debug, Clone)]
    struct MockResource {
        pub name: String,
    }

    impl HasId for MockResource {
        fn id(&self) -> &str {
            &self.name
        }
    }

    static FRUITS: LazyLock<Vec<String>> = LazyLock::new(|| {
        vec![
            "apple".to_string(),
            "kumquat".to_string(),
            "litchi".to_string(),
            "papaya".to_string(),
            "pear".to_string(),
            "mangosteen".to_string(),
            "orange".to_string(),
        ]
    });

    fn pick_some_fruit() -> Vec<MockResource> {
        let mut result = Vec::new();
        for name in FRUITS.iter() {
            result.push(MockResource { name: name.clone() });
        }

        result
    }

    #[test]
    fn rendezvous_hash_basic_functionality() {
        let mut ring = RendezvousRing::new();
        let resources = pick_some_fruit();

        // Add resources
        for resource in &resources {
            ring.add(Box::new(resource.clone()));
        }

        // Test locate
        let key = "test-key";
        let located = ring.locate(key);
        assert!(located.is_some());
        let first_location = located.expect("should have location").id();

        // Test consistency - same key should always map to same resource
        for _ in 0..10 {
            let located = ring.locate(key).expect("should have location");
            assert_eq!(located.id(), first_location);
        }

        // Test different keys map to different resources (mostly)
        let mut locations = std::collections::HashSet::new();
        for i in 0..100 {
            let key = format!("key-{}", i);
            if let Some(resource) = ring.locate(&key) {
                locations.insert(resource.id().to_string());
            }
        }
        // Should use multiple resources
        assert!(locations.len() > 1);
    }

    #[test]
    fn rendezvous_hash_empty_ring() {
        let ring = RendezvousRing::new();
        assert_eq!(ring.resource_count(), 0);
        assert!(ring.is_empty());
        assert!(ring.locate("any-key").is_none());
    }

    #[test]
    fn rendezvous_hash_single_node() {
        let mut ring = RendezvousRing::new();
        let resource = MockResource {
            name: "single".to_string(),
        };
        ring.add(Box::new(resource));

        assert_eq!(ring.resource_count(), 1);
        assert!(!ring.is_empty());

        // Everything should map to the single node
        for i in 0..10 {
            let key = format!("key-{}", i);
            let located = ring.locate(&key).expect("should find single node");
            assert_eq!(located.id(), "single");
        }
    }

    #[test]
    fn rendezvous_hash_remove_resources() {
        let mut ring = RendezvousRing::new();
        let resources = pick_some_fruit();

        // Add all resources
        for resource in &resources {
            ring.add(Box::new(resource.clone()));
        }
        assert_eq!(ring.resource_count(), resources.len());

        // Remove one resource
        let to_remove = &resources[0];
        let boxed_remove: Box<dyn HasId> = Box::new(to_remove.clone());
        ring.remove(&boxed_remove);
        assert_eq!(ring.resource_count(), resources.len() - 1);

        // Verify it's not returned by locate
        for i in 0..100 {
            let key = format!("key-{}", i);
            if let Some(located) = ring.locate(&key) {
                assert_ne!(located.id(), to_remove.id());
            }
        }
    }

    #[test]
    fn rendezvous_hash_adding_same_resource_replaces() {
        let mut ring = RendezvousRing::new();

        let resource1 = MockResource {
            name: "duplicate".to_string(),
        };
        let resource2 = MockResource {
            name: "duplicate".to_string(),
        };

        ring.add(Box::new(resource1));
        assert_eq!(ring.resource_count(), 1);

        // Adding same ID should replace, not add
        ring.add(Box::new(resource2));
        assert_eq!(ring.resource_count(), 1);
    }

    #[test]
    fn rendezvous_hash_weighted_resources() {
        let mut ring = RendezvousRing::new();

        let light = MockResource {
            name: "light".to_string(),
        };
        let heavy = MockResource {
            name: "heavy".to_string(),
        };

        // Add with different weights
        ring.add_weighted(Box::new(light.clone()), 1.0).expect("valid weight");
        ring.add_weighted(Box::new(heavy.clone()), 10.0).expect("valid weight");

        // Count distribution
        let mut light_count = 0;
        let mut heavy_count = 0;

        for i in 0..1000 {
            let key = format!("test-key-{}", i);
            if let Some(located) = ring.locate(&key) {
                if located.id() == "light" {
                    light_count += 1;
                } else {
                    heavy_count += 1;
                }
            }
        }

        // Heavy should get significantly more keys
        assert!(heavy_count > light_count * 5);
    }

    #[test]
    fn lookup_hashes_only_the_key() {
        let hasher = RecordingHasher::default();
        let mut ring = RendezvousRing::new_with_hasher(hasher.clone());
        for name in ["c", "bc"] {
            ring.add(Box::new(MockResource { name: name.into() }));
        }
        ring.locate("ab");
        ring.locate("c");

        // Two adds, each hashing a suffixed node ID. Then two lookups, each hashing its key once,
        // and the key `c` does not hash the same bytes as the node `c`.
        let hashed = hasher.0.lock().expect("poisoned mutex");
        assert_eq!(
            *hashed,
            [b"c\xFF".to_vec(), b"bc\xFF".to_vec(), b"ab".to_vec(), b"c".to_vec()]
        );
    }

    /// Scores every node in order with no shortcuts: the definition `locate` has to match.
    fn owner_by_definition<'a, H: ConsistentHasher>(ring: &'a RendezvousRing<H>, key: &str) -> Option<&'a str> {
        let key_hash = ring.algorithm.hash(key.as_bytes());
        let mut best: Option<(f64, &Node)> = None;
        for node in &ring.nodes {
            let value = mix(key_hash, node.hash) as f64 / u64::MAX as f64;
            let score = value.ln() / node.weight;
            if best.is_none_or(|(best_score, _)| score > best_score) {
                best = Some((score, node));
            }
        }
        best.map(|(_, node)| node.resource.id())
    }

    /// Ring sizes on both sides of every threshold in `locate`.
    const SIZES: [usize; 8] = [
        1,
        SCORE_ALL_UP_TO,
        SCORE_ALL_UP_TO + 1,
        HEAD_LEN - 1,
        HEAD_LEN,
        HEAD_LEN + 1,
        HEAD_LEN + 9,
        2 * HEAD_LEN + 2,
    ];

    #[test]
    fn shortcuts_never_change_the_owner() {
        let weightings: [&[f64]; 6] = [
            &[1.0],
            &[1.0, 2.0, 4.0, 0.5, 3.0],
            &[1.0, 1.0, 1.0, 1.0, 1e6],
            &[1e-300, 1.0, 1e300],
            // Weights whose reciprocals overflow, then ones whose reciprocals are subnormal.
            &[5e-324, 1e-310, 1.0],
            &[f64::MAX, 1e308, 1.0],
        ];
        for size in SIZES {
            for weights in weightings {
                let mut ring = RendezvousRing::new();
                for i in 0..size {
                    let node = MockResource {
                        name: format!("node-{i}"),
                    };
                    ring.add_weighted(Box::new(node), weights[i % weights.len()])
                        .expect("valid weight");
                }
                for k in 0..500 {
                    let key = format!("key-{k}");
                    assert_eq!(
                        ring.locate(&key).map(|owner| owner.id()),
                        owner_by_definition(&ring, &key),
                        "{size} nodes weighted {weights:?}, {key}"
                    );
                }
            }
        }
    }

    /// Gives every node ID the same hash, so every node has the same value for a key.
    #[derive(Clone)]
    struct TiedNodesHasher;

    impl ConsistentHasher for TiedNodesHasher {
        fn new() -> Self {
            Self
        }

        fn hash(&self, bytes: &[u8]) -> u64 {
            if bytes.last() == Some(&NODE_ID_SUFFIX) {
                return 42;
            }
            // FNV-1a, so that keys differ.
            bytes.iter().fold(0xCBF2_9CE4_8422_2325, |hash, byte| {
                (hash ^ u64::from(*byte)).wrapping_mul(0x0100_0000_01B3)
            })
        }

        fn name(&self) -> &'static str {
            "tied-nodes"
        }
    }

    fn assert_first_node_wins_everything<H: ConsistentHasher>(hasher: H) {
        for size in SIZES {
            let mut ring = RendezvousRing::new_with_hasher(hasher.clone());
            for i in 0..size {
                ring.add(Box::new(MockResource {
                    name: format!("node-{i}"),
                }));
            }
            for k in 0..50 {
                let owner = ring.locate(&format!("key-{k}")).expect("nonempty ring");
                assert_eq!(owner.id(), "node-0", "{size} nodes with {}", hasher.name());
            }
        }
    }

    #[test]
    fn ties_go_to_the_earliest_added_node() {
        // Every node ties on a finite score.
        assert_first_node_wins_everything(TiedNodesHasher);
        // Every hash is 1, so every value is zero and every score is negative infinity.
        assert_first_node_wins_everything(RecordingHasher::default());
    }

    #[test]
    fn mix_is_the_splitmix64_finalizer() {
        // The first output of splitmix64 seeded with zero: the finalizer applied to its increment.
        assert_eq!(mix(0x9E37_79B9_7F4A_7C15, 0), 0xE220_A839_7B1D_CDAF);
        assert_eq!(mix(0, 0x9E37_79B9_7F4A_7C15), 0xE220_A839_7B1D_CDAF);
    }

    #[test]
    fn placement_depends_on_weight_ratios_not_scale() {
        // Scaling by a power of two is exact in floating point, so every key must stay put.
        let place = |scale: f64| -> Vec<String> {
            let mut ring = RendezvousRing::new();
            for (name, weight) in [("one", 1.0), ("two", 2.0), ("four", 4.0)] {
                ring.add_weighted(Box::new(MockResource { name: name.into() }), weight * scale)
                    .expect("valid weight");
            }
            (0..2000)
                .map(|i| ring.locate(&format!("key-{i}")).expect("nonempty ring").id().to_owned())
                .collect()
        };

        let unscaled = place(1.0);
        for exponent in [-500, -40, -10, 10, 40, 500] {
            assert_eq!(place(2f64.powi(exponent)), unscaled, "weights scaled by 2^{exponent}");
        }

        let wins = |name: &str| unscaled.iter().filter(|owner| *owner == name).count();
        assert!(wins("one") < wins("two") && wins("two") < wins("four"));
    }

    #[test]
    fn invalid_weights_do_not_insert_replace_or_update() {
        let node = || -> Box<dyn HasId> { Box::new(MockResource { name: "node".into() }) };
        for weight in [0.0, -0.0, -1.0, f64::NAN, f64::INFINITY, f64::NEG_INFINITY] {
            let mut ring = RendezvousRing::new();
            assert!(matches!(
                ring.add_weighted(node(), weight),
                Err(EndOfLine::InvalidWeight)
            ));
            assert!(ring.is_empty());
            ring.add(node());
            assert!(matches!(
                ring.add_weighted(node(), weight),
                Err(EndOfLine::InvalidWeight)
            ));
            assert!(matches!(
                ring.update_weight(&node(), weight),
                Err(EndOfLine::InvalidWeight)
            ));
            assert_eq!(ring.resource_count(), 1);
            assert_eq!(ring.get_weight(node().as_ref()), Some(1.0));
            assert_eq!(ring.locate("key").expect("original resource").id(), "node");
        }
    }

    #[test]
    fn rendezvous_hash_weight_updates() {
        let mut ring = RendezvousRing::new();

        let resource = MockResource {
            name: "weighted".to_string(),
        };
        let boxed_resource: Box<dyn HasId> = Box::new(resource.clone());

        // Add with initial weight
        ring.add_weighted(Box::new(resource.clone()), 5.0)
            .expect("valid weight");
        assert_eq!(ring.get_weight(boxed_resource.as_ref()), Some(5.0));

        // Update weight
        assert!(ring.update_weight(&boxed_resource, 10.0).is_ok());
        assert_eq!(ring.get_weight(boxed_resource.as_ref()), Some(10.0));

        // Try to update non-existent resource
        let nonexistent = MockResource {
            name: "nonexistent".to_string(),
        };
        let boxed_nonexistent: Box<dyn HasId> = Box::new(nonexistent);
        assert!(ring.update_weight(&boxed_nonexistent, 5.0).is_err());
    }

    #[test]
    fn rendezvous_hash_consistency_after_changes() {
        let mut ring = RendezvousRing::new();
        let resources = pick_some_fruit();

        // Add initial resources
        for resource in resources.iter().take(3) {
            ring.add(Box::new(resource.clone()));
        }

        // Map some keys
        let mut initial_mappings = std::collections::HashMap::new();
        for i in 0..50 {
            let key = format!("stable-key-{}", i);
            if let Some(located) = ring.locate(&key) {
                initial_mappings.insert(key, located.id().to_string());
            }
        }

        // Add more resources
        ring.add(Box::new(resources[3].clone()));

        // Check that most keys still map to same resources
        let mut unchanged = 0;
        for (key, original_location) in &initial_mappings {
            if let Some(located) = ring.locate(key)
                && located.id() == original_location
            {
                unchanged += 1;
            }
        }

        // Some keys should remain unchanged, but rendezvous hashing redistributes more than consistent hashing
        // With 4 nodes, adding a 5th should cause about 20% redistribution
        assert!(
            unchanged > initial_mappings.len() / 2,
            "Too much redistribution: {}/{} keys remained unchanged",
            unchanged,
            initial_mappings.len()
        );
    }
}
