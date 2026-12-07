use std::collections::{BTreeSet, HashMap};

use crate::hashes::{ConsistentHasher, DefaultHasher};
use crate::{HasId, HashRing};

/// A consistent hash ring implementation.
#[derive(Debug)]
pub struct ConsistentRing<H = DefaultHasher>
where
    H: ConsistentHasher,
{
    /// The number of replicas of each resource to insert into the ring. Ring size = replicas * entries.
    replicas: usize,
    /// The resources we're tracking.
    resources: HashMap<String, Box<dyn HasId>>,
    /// Ordered by position, then resource ID and replica index for deterministic ties.
    hashring: BTreeSet<(u64, String, usize)>,
    /// The hash function to use
    hasher: H,
}

impl Default for ConsistentRing {
    fn default() -> Self {
        Self::new_with_hasher(DefaultHasher::new())
    }
}

impl<H> HashRing for ConsistentRing<H>
where
    H: ConsistentHasher,
{
    type Resource = Box<dyn HasId>;

    fn add(&mut self, resource: Self::Resource) {
        let id = resource.id();

        for i in 0..self.replicas {
            let replica = self.replica_entry(id, i);
            self.hashring.insert(replica);
        }

        self.resources.insert(id.to_owned(), resource);
    }

    fn remove(&mut self, resource: &Self::Resource) {
        self.remove_by_id(resource.id());
    }

    fn locate(&self, id: &str) -> Option<&Self::Resource> {
        let hashed_id = self.hasher.hash(id.as_bytes());

        // The empty string and zero are lower bounds for the tie-breaking fields.
        let (_, resource_id, _) = self
            .hashring
            .range((hashed_id, String::new(), 0)..)
            .next()
            .or_else(|| self.hashring.first())?;
        self.resources.get(resource_id)
    }

    fn resource_count(&self) -> usize {
        self.resources.len()
    }

    fn len(&self) -> usize {
        self.hashring.len()
    }

    fn is_empty(&self) -> bool {
        self.hashring.is_empty()
    }
}

impl ConsistentRing {
    pub fn new() -> Self {
        Self::default()
    }

    /// Create a ring with `replicas` positions per resource.
    ///
    /// # Panics
    /// Panics if `replicas` is zero.
    pub fn new_with_replica_count(replicas: usize) -> Self {
        Self::new_with_hasher_and_replicas(DefaultHasher::new(), replicas)
    }
}

impl<H> ConsistentRing<H>
where
    H: ConsistentHasher,
{
    pub fn new_with_hasher(hasher: H) -> Self {
        Self::new_with_hasher_and_replicas(hasher, 4)
    }

    /// Create a ring with a custom hasher and `replicas` positions per resource.
    ///
    /// # Panics
    /// Panics if `replicas` is zero.
    pub fn new_with_hasher_and_replicas(hasher: H, replicas: usize) -> Self {
        assert!(replicas > 0, "replica count must be nonzero");
        Self {
            replicas,
            resources: HashMap::new(),
            hashring: BTreeSet::new(),
            hasher,
        }
    }

    fn replica_entry(&self, id: &str, i: usize) -> (u64, String, usize) {
        // The final colon separates even IDs ending in digits from the decimal index.
        (self.hasher.hash(format!("{id}:{i}").as_bytes()), id.to_owned(), i)
    }

    fn remove_by_id(&mut self, id: &str) -> Option<Box<dyn HasId>> {
        let resource = self.resources.remove(id)?;
        for i in 0..self.replicas {
            let replica = self.replica_entry(id, i);
            self.hashring.remove(&replica);
        }
        Some(resource)
    }

    /// Remove a resource by its ID string
    pub fn remove(&mut self, id: &str) -> Result<Box<dyn HasId>, String> {
        self.remove_by_id(id)
            .ok_or_else(|| format!("Resource '{}' not found", id))
    }

    pub fn hasher_name(&self) -> &'static str {
        self.hasher.name()
    }

    /// Get a raw hash value for testing purposes
    pub fn hash_key(&self, key: &str) -> u64 {
        self.hasher.hash(key.as_bytes())
    }
}

#[cfg(test)]
mod tests {
    use std::sync::LazyLock;

    use super::*;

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

    #[derive(Clone)]
    struct FirstByteHasher;

    impl ConsistentHasher for FirstByteHasher {
        fn new() -> Self {
            Self
        }

        fn hash(&self, bytes: &[u8]) -> u64 {
            u64::from(bytes[0])
        }

        fn name(&self) -> &'static str {
            "first-byte"
        }
    }

    #[test]
    fn lookup_uses_clockwise_successor_including_wraparound() {
        let mut ring = ConsistentRing::new_with_hasher_and_replicas(FirstByteHasher, 1);
        for name in ["b", "d"] {
            ring.add(Box::new(MockResource { name: name.into() }));
        }
        for (key, expected) in [("a", "b"), ("b", "b"), ("c", "d"), ("d", "d"), ("e", "b")] {
            assert_eq!(ring.locate(key).expect("nonempty ring").id(), expected);
        }
    }

    #[test]
    fn locations_behave_as_expected() {
        // This test knows about how we generate id hashes.
        // Make a ring with a single replica per resource.
        let mut ring = ConsistentRing::new_with_replica_count(1);
        ring.add(Box::new(MockResource {
            name: "pecan".to_string(),
        }));
        ring.add(Box::new(MockResource {
            name: "walnut".to_string(),
        }));

        let location = ring.locate("pecan:0").expect("pecan:0 should be there");
        assert_eq!(location.id(), "pecan");

        let location = ring.locate("walnut:0").expect("walnut:0 should be there");
        assert_eq!(location.id(), "walnut");
    }

    #[test]
    fn adding_new_replicas_moves_locations() {
        let fruits = pick_some_fruit();
        let mut fruit_iter = fruits.into_iter();
        let mut ring = ConsistentRing::new_with_replica_count(2);

        let f = fruit_iter.next().expect("there should be a first fruitd");
        ring.add(Box::new(f));
        assert_eq!(ring.len(), 2);
        assert_eq!(ring.resource_count(), 1);

        let location = ring
            .locate("nom nom nom")
            .expect("everything should have a home of some kind");
        assert_eq!(location.id(), "apple");

        for f in fruit_iter.by_ref().take(2) {
            ring.add(Box::new(f));
        }
        let keys: Vec<String> = (0..200).map(|i| format!("nom {i}")).collect();
        let before: Vec<String> = keys
            .iter()
            .map(|key| ring.locate(key).expect("everything should have a home").id().to_owned())
            .collect();

        let newcomers: Vec<MockResource> = fruit_iter.collect();
        for f in &newcomers {
            ring.add(Box::new(f.clone()));
        }

        assert_eq!(ring.len(), FRUITS.len() * 2);
        assert_eq!(ring.resource_count(), FRUITS.len());

        // Exact owners depend on the hasher. This does not: a key stays put or moves to a newcomer.
        let mut moved = 0;
        for (key, old_owner) in keys.iter().zip(&before) {
            let owner = ring.locate(key).expect("everything should have a home").id();
            if owner != old_owner {
                moved += 1;
                assert!(
                    newcomers.iter().any(|f| f.name == owner),
                    "{key} moved from {old_owner} to {owner}, which was already in the ring"
                );
            }
        }
        assert!(moved > 0, "newcomers should take over some keys");
    }

    #[test]
    fn digit_suffix_does_not_alias_replica_index() {
        let mut ring = ConsistentRing::new_with_replica_count(11);
        for name in ["node", "node1"] {
            ring.add(Box::new(MockResource { name: name.into() }));
        }
        assert_ne!(ring.replica_entry("node", 10).0, ring.replica_entry("node1", 0).0);
        assert_eq!(ring.locate("node:10").expect("replica 10").id(), "node");
        assert_eq!(ring.locate("node1:0").expect("replica 0").id(), "node1");
    }

    #[test]
    fn colliding_replicas_keep_their_owners() {
        for names in [["node", "node1"], ["node1", "node"]] {
            let mut ring = ConsistentRing::new_with_hasher_and_replicas(FirstByteHasher, 2);
            for name in names {
                ring.add(Box::new(MockResource { name: name.into() }));
            }
            assert!(ring.remove("not-there").is_err());
            assert_eq!(ring.len(), 4);
            assert_eq!(ring.locate("n").expect("tie winner").id(), "node");
            let node: Box<dyn HasId> = Box::new(MockResource { name: "node".into() });
            HashRing::remove(&mut ring, &node);
            assert_eq!(ring.len(), 2);
            assert_eq!(ring.locate("n").expect("remaining owner").id(), "node1");
            ring.remove("node1").expect("last owner");
            assert!(ring.is_empty());
        }
    }

    #[test]
    fn invalid_weights_are_rejected_though_weights_are_ignored() {
        let node = || -> Box<dyn HasId> { Box::new(MockResource { name: "node".into() }) };
        let mut ring = ConsistentRing::new();
        for weight in [0.0, -1.0, f64::NAN, f64::INFINITY] {
            assert!(matches!(
                ring.add_weighted(node(), weight),
                Err(crate::EndOfLine::InvalidWeight)
            ));
            assert!(ring.is_empty());
        }
        ring.add_weighted(node(), 64.0).expect("valid weight");
        assert_eq!(ring.resource_count(), 1);
    }

    #[test]
    #[should_panic(expected = "replica count must be nonzero")]
    fn zero_replicas_are_rejected() {
        ConsistentRing::new_with_replica_count(0);
    }

    #[test]
    #[should_panic(expected = "replica count must be nonzero")]
    fn zero_replicas_with_custom_hasher_are_rejected() {
        ConsistentRing::new_with_hasher_and_replicas(FirstByteHasher, 0);
    }

    #[test]
    fn single_node_rings() {
        let mut ring = ConsistentRing::new_with_replica_count(5);
        let durian = MockResource {
            name: "durian".to_string(),
        };
        ring.add(Box::new(durian)); // nobody likes being next to durian
        let location = ring.locate("a").expect("everything should have a home of some kind");
        assert_eq!(location.id(), "durian");
        let location = ring.locate("z").expect("everything should have a home of some kind");
        assert_eq!(location.id(), "durian");
    }

    #[test]
    fn adding_same_resource_twice() {
        let fruits = pick_some_fruit();
        let mut ring = ConsistentRing::new_with_replica_count(5);
        for f in fruits.clone().into_iter() {
            ring.add(Box::new(f));
        }
        assert_eq!(ring.len(), FRUITS.len() * 5);
        assert_eq!(ring.resource_count(), FRUITS.len());

        for f in fruits.into_iter() {
            ring.add(Box::new(f));
        }
        assert_eq!(
            ring.len(),
            FRUITS.len() * 5,
            "adding resources we already have should be a no-op"
        );
        assert_eq!(
            ring.resource_count(),
            FRUITS.len(),
            "adding resources we already have should be a no-op"
        );
    }
}
