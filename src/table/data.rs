use core::borrow::Borrow;
use std::borrow::Cow;
use std::convert::TryInto;
use std::marker::PhantomData;
use std::sync::Arc;

use serde::{Deserialize, Serialize};
use serde_bytes::ByteBuf;
use tokio::sync::Notify;

use garage_db as db;

use garage_util::data::*;
use garage_util::error::*;
use garage_util::migrate::Migrate;

use garage_rpc::system::System;

use crate::crdt::Crdt;
use crate::gc::GcTodoEntry;
use crate::merkle::MerkleUpdate;
use crate::metrics::*;
use crate::replication::*;
use crate::schema::*;
use crate::util::*;

pub struct TableData<F: TableSchema, R: TableReplication> {
	system: Arc<System>,

	pub instance: F,
	pub replication: R,

	pub store: db::TypedTree<TreeKey, EntryBytes<F>>,

	// TODO: migrate to TypedTree
	pub(crate) merkle_tree: db::Tree,
	pub(crate) merkle_todo: db::TypedTree<TreeKey, MerkleUpdate>,
	pub(crate) merkle_todo_notify: Notify,

	pub(crate) insert_queue: db::TypedTree<TreeKey, EntryBytes<F>>,
	pub(crate) insert_queue_notify: Arc<Notify>,

	// TODO: migrate to TypedTree
	pub(crate) gc_todo: db::Tree,

	pub(crate) metrics: TableMetrics,
}

/// Represents a pair `(partition_key_hash, sort_key)`, where
/// `partition_key_hash` is a 32-bytes [`Hash`] and `sort_key` is a byte slice
/// of a variable size (can be empty).
///
/// See the [`partition`] and [`sort`] methods to access the two components of a
/// [`TreeKey`] pair.
#[derive(Clone, Debug, PartialOrd, Ord, PartialEq, Eq, Deserialize, Serialize)]
#[serde(transparent)]
pub struct TreeKey(
	// We represent a TreeKey as its underlying serialized bytes directly. This
	// allows TreeKey to be used transparently in serialized values (eg RPC
	// messages) and saves some unnecessary decoding/encoding roundtrips.
	ByteBuf,
);

/// [`EntryBytes<F>`] is raw bytes that encode an table entry `F::E`.
///
/// Table entries are sometimes manipulated as raw bytes before being decoded:
/// they are sent through RPCs as-is, and their hash is computed on their
/// encoded bytes. This wrapper type allows operating on the serialized bytes of
/// an entry while allowing to later obtain the actual entry using
/// `[EntryBytes::decode_entry]`.
#[derive(Deserialize, Serialize)]
// override the inferred bound on F so that we don't require it to be
// Deserialize or Serialize
#[serde(transparent, bound = "F: TableSchema")]
pub struct EntryBytes<F: TableSchema> {
	bytes: ByteBuf,
	_phantom: PhantomData<F::E>,
}

impl<F: TableSchema, R: TableReplication> TableData<F, R> {
	pub fn new(system: Arc<System>, instance: F, replication: R, db: &db::Db) -> Arc<Self> {
		let store = db
			.open_typed_tree(format!("{}:table", F::TABLE_NAME))
			.expect("Unable to open DB tree");

		let merkle_tree = db
			.open_tree(format!("{}:merkle_tree", F::TABLE_NAME))
			.expect("Unable to open DB Merkle tree tree");
		let merkle_todo = db
			.open_typed_tree(format!("{}:merkle_todo", F::TABLE_NAME))
			.expect("Unable to open DB Merkle TODO tree");

		let insert_queue = db
			.open_typed_tree(format!("{}:insert_queue", F::TABLE_NAME))
			.expect("Unable to open insert queue DB tree");

		let gc_todo = db
			.open_tree(format!("{}:gc_todo_v2", F::TABLE_NAME))
			.expect("Unable to open GC DB tree");

		let metrics = TableMetrics::new(
			F::TABLE_NAME,
			store.untyped().clone(),
			merkle_tree.clone(),
			merkle_todo.untyped().clone(),
			insert_queue.untyped().clone(),
			gc_todo.clone(),
		);

		Arc::new(Self {
			system,
			instance,
			replication,
			store,
			merkle_tree,
			merkle_todo,
			merkle_todo_notify: Notify::new(),
			insert_queue,
			insert_queue_notify: Arc::new(Notify::new()),
			gc_todo,
			metrics,
		})
	}

	// Read functions

	pub fn read_entry(&self, p: &F::P, s: &F::S) -> Result<Option<EntryBytes<F>>, Error> {
		let tree_key = self.tree_key(p, s);
		let entry_opt = self.store.get(&tree_key)?;
		Ok(entry_opt)
	}

	pub fn read_range(
		&self,
		partition_key: &F::P,
		start: &Option<F::S>,
		filter: &Option<F::Filter>,
		limit: usize,
		enumeration_order: EnumerationOrder,
	) -> Result<Vec<Arc<EntryBytes<F>>>, Error> {
		let partition_hash = partition_key.hash();
		match enumeration_order {
			EnumerationOrder::Forward => {
				let first_key = match start {
					None => TreeKey::new_partition(partition_hash),
					Some(sk) => TreeKey::new(partition_hash, sk.sort_key()),
				};
				let range = self.store.range(first_key..)?;
				self.read_range_aux(partition_hash, range, filter, limit)
			}
			EnumerationOrder::Reverse => match start {
				Some(sk) => {
					let last_key = TreeKey::new(partition_hash, sk.sort_key());
					let range = self.store.range_rev(..=last_key)?;
					self.read_range_aux(partition_hash, range, filter, limit)
				}
				None => {
					let mut last_key_p = partition_hash;
					let lower =
						u128::from_be_bytes(last_key_p.as_slice()[16..32].try_into().unwrap());
					last_key_p.as_slice_mut()[16..32]
						.copy_from_slice(&u128::to_be_bytes(lower + 1));
					let last_key = TreeKey::new_partition(last_key_p);
					let range = self.store.range_rev(..last_key)?;
					self.read_range_aux(partition_hash, range, filter, limit)
				}
			},
		}
	}

	fn read_range_aux(
		&self,
		partition_hash: Hash,
		range: db::TypedIter<TreeKey, EntryBytes<F>>,
		filter: &Option<F::Filter>,
		limit: usize,
	) -> Result<Vec<Arc<EntryBytes<F>>>, Error> {
		let mut ret = vec![];
		for item in range {
			let (key, value) = item?;
			if key.partition() != partition_hash {
				break;
			}
			let keep = match filter {
				None => true,
				Some(f) => {
					let entry = value.decode_entry()?;
					F::matches_filter(&entry, f)
				}
			};
			if keep {
				ret.push(Arc::new(value));
			}
			if ret.len() >= limit {
				break;
			}
		}
		Ok(ret)
	}

	// Mutation functions
	// When changing this code, take care of propagating modifications correctly:
	// - When an entry is modified or deleted, call the updated() function
	//   on the table instance
	// - When an entry is modified or deleted, add it to the merkle updater's todo list.
	//   This has to be done atomically with the modification for the merkle updater
	//   to maintain consistency. The merkle updater must then be notified with todo_notify.
	// - When an entry is updated to be a tombstone, add it to the gc_todo tree

	pub(crate) fn update_many<T: Borrow<EntryBytes<F>>>(&self, entries: &[T]) -> Result<(), Error> {
		for update_bytes in entries.iter() {
			self.update_entry(update_bytes.borrow())?;
		}
		Ok(())
	}

	pub(crate) fn update_entry(&self, update_bytes: &EntryBytes<F>) -> Result<(), Error> {
		let update = update_bytes.decode_entry()?;

		self.update_entry_with(
			update.partition_key(),
			update.sort_key(),
			|_tx, ent| match ent {
				Some(mut ent) => {
					ent.merge(&update);
					Ok(ent)
				}
				None => Ok(update.clone()),
			},
		)?;
		Ok(())
	}

	pub fn update_entry_with(
		&self,
		partition_key: &F::P,
		sort_key: &F::S,
		update_fn: impl Fn(&mut db::Transaction, Option<F::E>) -> db::TxOpResult<F::E>,
	) -> Result<Option<F::E>, Error> {
		let tree_key = self.tree_key(partition_key, sort_key);

		let changed = self.store.db().transaction(|tx| {
			let (old_entry, old_bytes, new_entry) = match self.store.tx_get(tx, &tree_key)? {
				Some(old_bytes) => {
					let old_entry = old_bytes.decode_entry().map_err(db::TxError::Abort)?;
					let new_entry = update_fn(tx, Some(old_entry.clone()))?;
					(Some(old_entry), Some(old_bytes), new_entry)
				}
				None => (None, None, update_fn(tx, None)?),
			};

			// Changed can be true in two scenarios
			// Scenario 1: the actual represented value changed,
			//   so of course the messagepack encoding changed as well
			// Scenario 2: the value didn't change but due to a migration in the
			//   data format, the messagepack encoding changed. In this case,
			//   we also have to write the migrated value in the table and update
			//   the associated Merkle tree entry.
			let new_bytes = EntryBytes::from_entry(&new_entry).map_err(db::TxError::Abort)?;
			let changed = Some(&new_bytes) != old_bytes.as_ref();
			drop(old_bytes);

			if changed {
				let new_bytes_hash = blake2sum(new_bytes.as_bytes());
				self.merkle_todo
					.tx_insert(tx, &tree_key, &MerkleUpdate::Update(new_bytes_hash))?;
				self.store.tx_insert(tx, &tree_key, &new_bytes)?;

				self.instance
					.updated(tx, old_entry.as_ref(), Some(&new_entry))?;

				Ok(Some((new_entry, new_bytes_hash)))
			} else {
				Ok(None)
			}
		})?;

		if let Some((new_entry, new_bytes_hash)) = changed {
			self.metrics
				.internal_update_counter
				.add(1, &self.metrics.attrs);

			let is_tombstone = new_entry.is_tombstone();
			self.merkle_todo_notify.notify_one();
			if is_tombstone {
				// We are only responsible for GC'ing this item if we are the
				// "leader" of the partition, i.e. the first node in the
				// set of nodes that replicates this partition.
				// This avoids GC loops and does not change the termination properties
				// of the GC algorithm, as in all cases GC is suspended if
				// any node of the partition is unavailable.
				// TODO: this probably breaks when the layout changes
				let nodes = self.replication.storage_nodes(&tree_key.partition())?;
				if nodes.first() == Some(&self.system.id) {
					GcTodoEntry::<F>::new(tree_key, new_bytes_hash).save(&self.gc_todo)?;
				}
			}

			Ok(Some(new_entry))
		} else {
			Ok(None)
		}
	}

	pub(crate) fn delete_if_equal(
		self: &Arc<Self>,
		k: &TreeKey,
		v: &EntryBytes<F>,
	) -> Result<bool, Error> {
		let removed = self
			.store
			.db()
			.transaction(|tx| match self.store.tx_get(tx, k)? {
				Some(cur_v) if &cur_v == v => {
					let old_entry = v.decode_entry().map_err(db::TxError::Abort)?;

					self.store.tx_remove(tx, k)?;
					self.merkle_todo
						.tx_insert(tx, k, &MerkleUpdate::Tombstone)?;

					self.instance.updated(tx, Some(&old_entry), None)?;
					Ok(true)
				}
				_ => Ok(false),
			})?;

		if removed {
			self.metrics
				.internal_delete_counter
				.add(1, &self.metrics.attrs);
			self.merkle_todo_notify.notify_one();
		}
		Ok(removed)
	}

	pub(crate) fn delete_if_equal_hash(
		self: &Arc<Self>,
		k: &TreeKey,
		vhash: Hash,
	) -> Result<bool, Error> {
		let removed = self
			.store
			.db()
			.transaction(|tx| match self.store.tx_get(tx, k)? {
				Some(cur_v) if blake2sum(cur_v.as_bytes()) == vhash => {
					let old_entry = cur_v.decode_entry().map_err(db::TxError::Abort)?;

					self.store.tx_remove(tx, k)?;
					self.merkle_todo
						.tx_insert(tx, k, &MerkleUpdate::Tombstone)?;

					self.instance.updated(tx, Some(&old_entry), None)?;
					Ok(true)
				}
				_ => Ok(false),
			})?;

		if removed {
			self.metrics
				.internal_delete_counter
				.add(1, &self.metrics.attrs);
			self.merkle_todo_notify.notify_one();
		}
		Ok(removed)
	}

	// ---- Insert queue functions ----

	pub(crate) fn queue_insert(
		&self,
		tx: &mut db::Transaction,
		ins: &F::E,
	) -> db::TxResult<(), Error> {
		let tree_key = self.tree_key(ins.partition_key(), ins.sort_key());

		let new_entry = match self.insert_queue.tx_get(tx, &tree_key)? {
			Some(old_v) => {
				let mut entry = old_v.decode_entry().map_err(db::TxError::Abort)?;
				entry.merge(ins);
				EntryBytes::from_entry(&entry)
			}
			None => EntryBytes::from_entry(ins),
		}
		.map_err(db::TxError::Abort)?;

		self.insert_queue.tx_insert(tx, &tree_key, &new_entry)?;

		let notif = self.insert_queue_notify.clone();
		tx.on_commit(move || notif.notify_one());

		Ok(())
	}

	// ---- Utility functions ----

	pub fn tree_key(&self, p: &F::P, s: &F::S) -> TreeKey {
		TreeKey::new(p.hash(), s.sort_key())
	}

	pub fn insert_queue_approximate_len(&self) -> Result<usize, Error> {
		Ok(self.insert_queue.approximate_len()?)
	}

	pub fn gc_todo_approximate_len(&self) -> Result<usize, Error> {
		Ok(self.gc_todo.approximate_len()?)
	}
}

impl TreeKey {
	pub fn new(partition: Hash, sort: &[u8]) -> Self {
		Self(ByteBuf::from([partition.as_slice(), sort].concat()))
	}

	pub fn new_partition(partition: Hash) -> Self {
		Self(ByteBuf::from(partition.to_vec()))
	}

	pub fn from_vec(v: Vec<u8>) -> Option<Self> {
		if v.len() >= 32 {
			Some(Self(ByteBuf::from(v)))
		} else {
			None
		}
	}

	pub fn min() -> Self {
		Self(ByteBuf::from([0; 32]))
	}

	pub fn min_of_prefix(prefix: &[u8]) -> Self {
		let mut v = prefix.to_vec();
		v.extend(std::iter::repeat_n(0u8, 32 - prefix.len()));
		Self(ByteBuf::from(v))
	}

	pub fn from_bytes(b: &[u8]) -> Option<Self> {
		Self::from_vec(b.to_vec())
	}

	pub fn partition(&self) -> Hash {
		Hash::try_from(&self.0[..32]).unwrap()
	}

	pub fn sort(&self) -> &[u8] {
		&self.0[32..]
	}

	pub fn as_bytes(&self) -> &[u8] {
		&self.0
	}

	pub fn into_vec(self) -> Vec<u8> {
		self.0.into_vec()
	}
}

impl db::DbBytes for TreeKey {
	fn encode(&self) -> Cow<'_, [u8]> {
		Cow::Borrowed(self.as_bytes())
	}

	fn decode(bytes: Vec<u8>) -> std::result::Result<Self, db::DecodeError> {
		let len = bytes.len();
		match Self::from_vec(bytes) {
			None => Err(db::DecodeError(
				format!("TreeKey: expected at least 32 bytes, got {}", len).into(),
			)),
			Some(k) => Ok(k),
		}
	}
}

// The lexicographic order on TreeKey is the same as the byte order after
// [`db::DbBytes::encode`].
impl db::DbOrdKey for TreeKey {}

impl<F: TableSchema> EntryBytes<F> {
	pub fn decode_entry(&self) -> Result<F::E, Error> {
		match Migrate::decode(&self.bytes) {
			Some(entry) => Ok(entry),
			None => {
				error!("Unable to decode entry of {}", F::TABLE_NAME);
				for line in hexdump::hexdump_iter(&self.bytes) {
					debug!("{}", line);
				}
				Err(Error::Message(format!(
					"Unable to decode entry of {}",
					F::TABLE_NAME
				)))
			}
		}
	}

	pub fn from_entry(ent: &F::E) -> Result<Self, Error> {
		ent.encode().map_err(Error::RmpEncode).map(Self::from_vec)
	}

	// Could be made public, but not necessary currently.
	pub(crate) fn as_bytes(&self) -> &[u8] {
		&self.bytes
	}

	// Must stay private!
	fn from_vec(v: Vec<u8>) -> Self {
		Self {
			bytes: ByteBuf::from(v),
			_phantom: PhantomData,
		}
	}
}

impl<F: TableSchema> db::DbBytes for EntryBytes<F> {
	fn encode(&self) -> Cow<'_, [u8]> {
		Cow::Borrowed(&self.bytes)
	}

	fn decode(bytes: Vec<u8>) -> std::result::Result<Self, db::DecodeError> {
		Ok(Self::from_vec(bytes))
	}
}

// This instance is defined manually to avoid requiring F to implement
// PartialEq.
impl<F: TableSchema> PartialEq for EntryBytes<F> {
	fn eq(&self, other: &EntryBytes<F>) -> bool {
		self.bytes.eq(&other.bytes)
	}
}
