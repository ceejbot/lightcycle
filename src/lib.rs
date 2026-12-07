//! A consistent hash ring implementation using configurable hash functions.
//!
//! LightCycle provides a way to distribute items to specific instances of otherwise-identical
//! resources in a balanced way. You have two choices of distribution method: the rendezvous hash,
//! and the more specific case of the consistent hash. The rendezvous hash is in more general use
//! and has better performance characteristics overall, but the consistent hash is still a fun
//! data structure. Both structures can be used for cache sharding, load balancing with session
//! affinity, distributed systems coordination, and light cycle distribution. For the users!

mod consistent;
pub mod hashes;
mod rendezvous;

pub use consistent::ConsistentRing;
use hashes::DefaultHasher;
pub use rendezvous::RendezvousRing;

/// Fun names! Use these or be boring.
pub type LightCycle<H = DefaultHasher> = ConsistentRing<H>;
pub type Recognizer<H = DefaultHasher> = RendezvousRing<H>;
///  Ty curtosis for the name for our error type!
pub type EndOfLine = LightCycleError;

/// Things that we can store in the ring must have an ID string they advertise.
/// This can be human-meaningful or not, but you must supply it.
pub trait HasId: std::fmt::Debug + Send + Sync {
    fn id(&self) -> &str;
}

pub trait HashRing {
    /// This type represents the resources we are distributing around the hash ring.
    /// It could be redis instances, load balancers, servers that have session affinities, etc.
    type Resource;

    /// Add a new resource to the hash ring. Stores replica keys distributed around the ring.
    fn add(&mut self, resource: Self::Resource);
    /// Remove a resource from the hash ring.
    fn remove(&mut self, resource: &Self::Resource);
    /// Given something you want to place on the ring, look up the matching resource to use.
    /// The id here is not a resource id, but instead something that needs to be stored or placed
    /// on one of the managed resources. An example would be a key for a cachable item that you
    /// want to choose a cache resource for.
    fn locate(&self, id: &str) -> Option<&Self::Resource>;
    /// Resource count.
    fn resource_count(&self) -> usize;
    /// Total number of entries in the ring.
    fn len(&self) -> usize;
    /// Is the hashring empty?
    fn is_empty(&self) -> bool;

    /// Add a new resource with a specific weight. Every ring returns
    /// [`LightCycleError::InvalidWeight`] without modifying itself unless the weight is finite and
    /// positive. Algorithms that don't support weighting then ignore the weight and behave like `add()`.
    fn add_weighted(&mut self, resource: Self::Resource, weight: f64) -> Result<(), EndOfLine> {
        // Used by ConsistentRing. The weight is checked though unused, so that code generic over
        // rings sees the same contract from each.
        validate_weight(weight)?;
        self.add(resource);
        Ok(())
    }

    /// Update the weight of an existing resource. Returns an error if the resource is not found
    /// or if the implementation doesn't support weight updates. Rendezvous rings require a finite,
    /// positive weight; on error the existing weight is unchanged.
    fn update_weight(&mut self, _resource: &Self::Resource, _weight: f64) -> Result<(), EndOfLine> {
        // Default implementation returns error - used by ConsistentRing
        Err(EndOfLine::WeightsUnsupported)
    }
}

pub(crate) fn validate_weight(weight: f64) -> Result<(), EndOfLine> {
    if weight.is_finite() && weight > 0.0 {
        Ok(())
    } else {
        Err(EndOfLine::InvalidWeight)
    }
}

/// Errors returned by hash ring operations.
///
/// More variants may arrive in a minor release, so a `match` on this needs a wildcard arm.
#[derive(Debug, Clone, thiserror::Error)]
#[non_exhaustive]
pub enum LightCycleError {
    /// Weights must be finite and strictly positive.
    #[error("Weight must be finite and positive")]
    InvalidWeight,
    /// The named resource is not present in the ring.
    #[error("Resource {id} not found")]
    NotFound { id: String },
    /// Returned by [`HashRing::update_weight`] for ring implementations that don't support weights.
    #[error("Weight updates not supported by this hash ring implementation")]
    WeightsUnsupported,
}
