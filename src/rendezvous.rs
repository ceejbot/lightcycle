//! The rendezvous hash data structure.
//!
//! The rendezvous hashing algorithm (also known as Highest Random Weight) hashes each key
//! together with each node's ID and assigns the key to the node with the highest score, where
//! the score is `ln(hash) / weight` for a hash normalized to `[0, 1]`. A node then wins a
//! share of keys proportional to its weight. This distributes the keys fairly by default while
//! allowing you to bias the distribution toward weighted nodes if you want. You might, for
//! example, have a node that has more memory capacity or a larger disk, and want to store more
//! items there. Only the ratios between weights matter, not their scale.
use crate::hashes::{ConsistentHasher, DefaultHasher};
use crate::{EndOfLine, HasId, HashRing, validate_weight};

/// Sits between the key and the node ID in the bytes we hash. No UTF-8 string contains 0xFF,
/// so two different (key, node) pairs never hash the same bytes.
const KEY_NODE_SEPARATOR: u8 = 0xFF;

/// A rendezvous hash ring implementation with support for weighted nodes.
#[derive(Debug)]
pub struct RendezvousRing<H = DefaultHasher>
where
    H: ConsistentHasher,
{
    /// The resources and their weights: (resource, weight)
    resources: Vec<(Box<dyn HasId>, f64)>,
    /// The hash function to use for rendezvous hashing
    algorithm: H,
}

impl<H> Default for RendezvousRing<H>
where
    H: ConsistentHasher,
{
    fn default() -> Self {
        Self {
            resources: Vec::new(),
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
        self.resources.retain(|(res, _)| res.id() != id);
    }

    fn locate(&self, id: &str) -> Option<&Self::Resource> {
        let mut best: Option<(f64, &Self::Resource)> = None;

        let mut hashed = id.as_bytes().to_vec();
        hashed.push(KEY_NODE_SEPARATOR);
        let prefix_len = hashed.len();

        for (resource, weight) in &self.resources {
            hashed.truncate(prefix_len);
            hashed.extend_from_slice(resource.id().as_bytes());
            let hash_value = self.algorithm.hash(&hashed);

            // Weighted rendezvous ranks nodes by hash^(1/weight) for a hash normalized to [0, 1].
            // We compare the logarithm of that instead. It ranks the same way, but the power
            // underflows to 0.0 for small weights and rounds to 1.0 for large ones, and every
            // node stuck at either end ties.
            let normalized_hash = hash_value as f64 / u64::MAX as f64;
            let score = normalized_hash.ln() / weight;

            // A score can be negative infinity (a hash of zero), so the first node has to win
            // without being compared. Ties go to the earliest-added node.
            if best.is_none_or(|(best_score, _)| score > best_score) {
                best = Some((score, resource));
            }
        }

        best.map(|(_, resource)| resource)
    }

    fn resource_count(&self) -> usize {
        self.resources.len()
    }

    fn len(&self) -> usize {
        // For rendezvous hashing, length equals resource count (no replicas).
        // This is the simplification over the consistent hash.
        self.resources.len()
    }

    fn is_empty(&self) -> bool {
        self.resources.is_empty()
    }

    fn add_weighted(&mut self, resource: Self::Resource, weight: f64) -> Result<(), EndOfLine> {
        validate_weight(weight)?;
        self.insert_resource(resource, weight);
        Ok(())
    }

    fn update_weight(&mut self, resource: &Self::Resource, weight: f64) -> Result<(), EndOfLine> {
        validate_weight(weight)?;
        let id = resource.id();

        for (res, current_weight) in &mut self.resources {
            if res.id() == id {
                *current_weight = weight;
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
            resources: Vec::new(),
            algorithm: hasher,
        }
    }

    fn insert_resource(&mut self, resource: Box<dyn HasId>, weight: f64) {
        self.resources.retain(|(res, _)| res.id() != resource.id());
        self.resources.push((resource, weight));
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
        self.resources
            .iter()
            .find(|(res, _)| res.id() == id)
            .map(|(_, weight)| *weight)
    }

    /// List all resources and their weights
    pub fn resources_with_weights(&self) -> Vec<(&dyn HasId, f64)> {
        self.resources
            .iter()
            .map(|(res, weight)| (res.as_ref(), *weight))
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
    fn key_and_node_id_do_not_run_together() {
        let hasher = RecordingHasher::default();
        let mut ring = RendezvousRing::new_with_hasher(hasher.clone());
        for name in ["c", "bc"] {
            ring.add(Box::new(MockResource { name: name.into() }));
        }
        ring.locate("ab");
        ring.locate("a");

        // Run together, the first and last of these would both be `abc`.
        let hashed = hasher.0.lock().expect("poisoned mutex");
        assert_eq!(
            *hashed,
            [
                b"ab\xFFc".to_vec(),
                b"ab\xFFbc".to_vec(),
                b"a\xFFc".to_vec(),
                b"a\xFFbc".to_vec()
            ]
        );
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
