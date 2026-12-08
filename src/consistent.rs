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
    /// The resources we're tracking. A replica names its resource by index into this.
    resources: Vec<Box<dyn HasId>>,
    /// The position of every replica on the ring, ascending. Replicas at the same position are
    /// ordered by resource ID, so the lowest ID wins a tie whatever the insertion order.
    positions: Vec<u64>,
    /// For each entry of `positions`, the index in `resources` of the resource it belongs to.
    /// Kept apart from the positions so that a search reads nothing but positions.
    owners: Vec<u32>,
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
        if let Some(index) = self.index_of(resource.id()) {
            // Same ID, so the same replica positions. Only the resource itself is new.
            self.resources[index] = resource;
            return;
        }

        let owner = u32::try_from(self.resources.len()).expect("a ring holds fewer than 2^32 resources");
        let id = resource.id();
        let mut arriving: Vec<u64> = (0..self.replicas).map(|i| self.replica_position(id, i)).collect();
        arriving.sort_unstable();

        // Merge the arriving replicas into the ring in place, highest first. Each one opens a
        // gap by sliding the replicas above it up to their final places, so every existing
        // replica moves at most once, in block copies.
        let mut unplaced = self.positions.len();
        let mut free = unplaced + arriving.len();
        self.positions.resize(free, 0);
        self.owners.resize(free, owner);
        for position in arriving.into_iter().rev() {
            let place = self.place_for(position, id, unplaced);
            let above = unplaced - place;
            self.positions.copy_within(place..unplaced, free - above);
            self.owners.copy_within(place..unplaced, free - above);
            free -= above + 1;
            unplaced = place;
            self.positions[free] = position;
            self.owners[free] = owner;
        }

        self.resources.push(resource);
    }

    fn remove(&mut self, resource: &Self::Resource) {
        self.remove_by_id(resource.id());
    }

    fn locate(&self, id: &str) -> Option<&Self::Resource> {
        let hashed_id = self.hasher.hash(id.as_bytes());

        // The key belongs to the first replica at or after its own position. Past the highest
        // replica, the clockwise successor is the lowest.
        let successor = self.positions.partition_point(|position| *position < hashed_id);
        let owner = self.owners.get(successor).or_else(|| self.owners.first())?;
        self.resources.get(*owner as usize)
    }

    fn resource_count(&self) -> usize {
        self.resources.len()
    }

    fn len(&self) -> usize {
        self.positions.len()
    }

    fn is_empty(&self) -> bool {
        self.positions.is_empty()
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
            resources: Vec::new(),
            positions: Vec::new(),
            owners: Vec::new(),
            hasher,
        }
    }

    fn replica_position(&self, id: &str, i: usize) -> u64 {
        // The final colon separates even IDs ending in digits from the decimal index.
        self.hasher.hash(format!("{id}:{i}").as_bytes())
    }

    /// Where a replica at `position` belonging to the resource `id` sorts among the first `len`
    /// replicas of the ring: after lower positions, and after lower IDs at the same position.
    fn place_for(&self, position: u64, id: &str, len: usize) -> usize {
        let positions = &self.positions[..len];
        let tied_from = positions.partition_point(|other| *other < position);
        let tied_to = tied_from + positions[tied_from..].partition_point(|other| *other == position);
        let lower_ids =
            self.owners[tied_from..tied_to].partition_point(|owner| self.resources[*owner as usize].id() < id);
        tied_from + lower_ids
    }

    fn index_of(&self, id: &str) -> Option<usize> {
        self.resources.iter().position(|resource| resource.id() == id)
    }

    fn remove_by_id(&mut self, id: &str) -> Option<Box<dyn HasId>> {
        let index = self.index_of(id)?;
        let resource = self.resources.remove(index);

        // Close up over the replicas of the resource that left. Every resource after it moved
        // down one place, so their replicas follow. The order of what remains is untouched.
        let gone = u32::try_from(index).expect("a ring holds fewer than 2^32 resources");
        let mut kept = 0;
        for replica in 0..self.owners.len() {
            let owner = self.owners[replica];
            if owner == gone {
                continue;
            }
            self.positions[kept] = self.positions[replica];
            self.owners[kept] = owner - u32::from(owner > gone);
            kept += 1;
        }
        self.positions.truncate(kept);
        self.owners.truncate(kept);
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

    /// Seven positions shared by every resource: a replica sits at its index digit.
    #[derive(Clone)]
    struct LastByteHasher;

    impl ConsistentHasher for LastByteHasher {
        fn new() -> Self {
            Self
        }

        fn hash(&self, bytes: &[u8]) -> u64 {
            bytes.last().copied().map_or(0, u64::from)
        }

        fn name(&self) -> &'static str {
            "last-byte"
        }
    }

    /// Checks every lookup against the definition: a key belongs to the lowest (position, ID)
    /// at or after its own position, or to the lowest of all when it is past every replica.
    fn assert_lookups_match_the_definition<H: ConsistentHasher>(ring: &ConsistentRing<H>, ids: &[String]) {
        let mut replicas: Vec<(u64, &str)> = ids
            .iter()
            .flat_map(|id| (0..ring.replicas).map(move |i| (ring.replica_position(id, i), id.as_str())))
            .collect();
        replicas.sort();
        assert_eq!(ring.len(), replicas.len());
        assert_eq!(ring.resource_count(), ids.len());

        for k in 0..200 {
            let key = format!("key-{k}");
            let hashed = ring.hash_key(&key);
            let expected = replicas
                .iter()
                .find(|(position, _)| *position >= hashed)
                .or(replicas.first())
                .map(|(_, id)| *id);
            assert_eq!(
                ring.locate(&key).map(|owner| owner.id()),
                expected,
                "{key} among {} resources with {}",
                ids.len(),
                ring.hasher_name()
            );
        }
    }

    fn churn_and_check<H: ConsistentHasher>(hasher: H) {
        let mut ring = ConsistentRing::new_with_hasher_and_replicas(hasher, 7);
        let mut ids: Vec<String> = Vec::new();
        assert_lookups_match_the_definition(&ring, &ids);

        // Arrive in an order that is not ID order, so that ties cannot fall out right by luck.
        for i in [5, 20, 0, 13, 7, 24, 1, 12, 19, 3, 8, 16, 2, 22, 10] {
            let name = format!("node-{i}");
            ring.add(Box::new(MockResource { name: name.clone() }));
            ids.push(name);
            assert_lookups_match_the_definition(&ring, &ids);
        }

        // Leave from the front, the middle and the back of the order they arrived in.
        for gone in ["node-5", "node-12", "node-10", "node-0"] {
            ring.remove(gone).expect("it was added");
            ids.retain(|id| id != gone);
            assert_lookups_match_the_definition(&ring, &ids);
        }

        // Adding an ID that is already present replaces the resource and moves nothing.
        ring.add(Box::new(MockResource { name: "node-3".into() }));
        assert_lookups_match_the_definition(&ring, &ids);

        ring.add(Box::new(MockResource { name: "node-0".into() }));
        ids.push("node-0".into());
        assert_lookups_match_the_definition(&ring, &ids);
    }

    #[test]
    fn lookups_match_the_definition_through_churn() {
        churn_and_check(DefaultHasher::new());
        // Every replica at one position, then every resource sharing the same seven.
        churn_and_check(FirstByteHasher);
        churn_and_check(LastByteHasher);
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
        assert_ne!(ring.replica_position("node", 10), ring.replica_position("node1", 0));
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
