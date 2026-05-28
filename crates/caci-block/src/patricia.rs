//! Patricia tree for block number → BlockPtr mapping.
//!
//! A radix tree keyed on `u64` block numbers with 256-way fanout per byte.
//! At most 8 levels deep for any u64 key. Sparse regions cost nothing —
//! null child pointers represent unallocated blocks.
//!
//! Each internal node tracks `max_gen` — the maximum `birth_gen` of any
//! leaf in its subtree. This enables efficient snapshot diffing: if
//! `max_gen <= snapshot_gen`, the entire subtree is unchanged.

use smallvec::SmallVec;

use crate::blockptr::BlockPtr;

/// Inline capacity for children arrays. Most internal nodes have few children
/// (dense block ranges share prefixes), so 4 inline slots avoids heap
/// allocation for the common case.
type Children = SmallVec<[(u8, Box<Node>); 4]>;

/// A node in the patricia tree.
///
/// Each node branches on one byte of the block number (big-endian order,
/// most significant byte first). Children are stored in a sorted SmallVec
/// to avoid heap allocation when the fanout is small.
#[derive(Debug)]
enum Node {
    /// Internal node with up to 256 children.
    Internal {
        /// The maximum `birth_gen` of any leaf in this subtree.
        max_gen: u64,
        /// Sparse children: (byte_value, child_node).
        /// Sorted by byte_value for binary search.
        children: Children,
    },
    /// Leaf node containing the block pointer.
    Leaf(BlockPtr),
}

/// A patricia tree mapping `u64` block numbers to [`BlockPtr`] values.
///
/// The tree is keyed on the big-endian byte representation of the block
/// number. With 256-way branching per byte, the tree is at most 8 levels
/// deep. In practice, block numbers are dense and low, so most paths are
/// 3-4 levels.
pub struct PatriciaTree {
    root: Option<Box<Node>>,
    /// Current generation counter, incremented on each write transaction.
    generation: u64,
    /// Number of leaves (allocated blocks).
    len: usize,
}

/// Extract byte `level` from a u64 key (big-endian order, level 0 = MSB).
#[inline]
fn key_byte(block_num: u64, level: usize) -> u8 {
    ((block_num >> (56 - level * 8)) & 0xFF) as u8
}

/// Find the index of `byte_val` in a sorted children vec.
#[inline]
fn find_child(children: &[(u8, Box<Node>)], byte_val: u8) -> Result<usize, usize> {
    children.binary_search_by_key(&byte_val, |(b, _)| *b)
}

impl Node {
    fn max_gen(&self) -> u64 {
        match self {
            Node::Internal { max_gen, .. } => *max_gen,
            Node::Leaf(bp) => bp.birth_gen,
        }
    }
}

impl PatriciaTree {
    /// Create an empty patricia tree.
    pub fn new() -> Self {
        Self {
            root: None,
            generation: 0,
            len: 0,
        }
    }

    /// Number of allocated blocks.
    pub fn len(&self) -> usize {
        self.len
    }

    /// Whether the tree is empty.
    pub fn is_empty(&self) -> bool {
        self.len == 0
    }

    /// Current generation counter.
    pub fn generation(&self) -> u64 {
        self.generation
    }

    /// Increment the generation counter (call at the start of each write txn).
    pub fn next_generation(&mut self) -> u64 {
        self.generation += 1;
        self.generation
    }

    /// Look up a block pointer by block number.
    pub fn get(&self, block_num: u64) -> Option<&BlockPtr> {
        let mut node = self.root.as_ref()?;
        for level in 0..8 {
            match node.as_ref() {
                Node::Leaf(bp) => return Some(bp),
                Node::Internal { children, .. } => {
                    let byte_val = key_byte(block_num, level);
                    match find_child(children, byte_val) {
                        Ok(idx) => node = &children[idx].1,
                        Err(_) => return None,
                    }
                }
            }
        }
        // After 8 levels we must be at a leaf
        match node.as_ref() {
            Node::Leaf(bp) => Some(bp),
            _ => None,
        }
    }

    /// Insert or update a block pointer. Returns the previous value if any.
    pub fn insert(&mut self, block_num: u64, bp: BlockPtr) -> Option<BlockPtr> {
        let old = Self::insert_recursive(&mut self.root, block_num, bp, 0);
        if old.is_none() {
            self.len += 1;
        }
        old
    }

    fn insert_recursive(
        slot: &mut Option<Box<Node>>,
        block_num: u64,
        bp: BlockPtr,
        level: usize,
    ) -> Option<BlockPtr> {
        if level == 8 {
            // At maximum depth — this slot is a leaf
            let old = match slot.take() {
                Some(node) => match *node {
                    Node::Leaf(old_bp) => Some(old_bp),
                    _ => None,
                },
                None => None,
            };
            *slot = Some(Box::new(Node::Leaf(bp)));
            return old;
        }

        match slot {
            None => {
                // Empty slot — create path down to leaf
                let leaf = Self::build_path(block_num, bp, level);
                *slot = Some(leaf);
                None
            }
            Some(node) => match node.as_mut() {
                Node::Leaf(_) => {
                    // Shouldn't happen at non-leaf level in a well-formed tree
                    // Replace with the new leaf
                    let old = match std::mem::replace(node, Box::new(Node::Leaf(bp))).as_ref() {
                        Node::Leaf(old_bp) => Some(*old_bp),
                        _ => None,
                    };
                    *node = Self::build_path(block_num, bp, level);
                    old
                }
                Node::Internal {
                    max_gen,
                    children,
                } => {
                    let byte_val = key_byte(block_num, level);
                    let old = match find_child(children, byte_val) {
                        Ok(idx) => {
                            let child_slot = &mut children[idx].1;
                            let mut child_opt = Some(std::mem::replace(
                                child_slot,
                                Box::new(Node::Leaf(bp)),
                            ));
                            let old = Self::insert_recursive(&mut child_opt, block_num, bp, level + 1);
                            // Safety: insert_recursive always leaves Some in the slot
                            *child_slot = child_opt.expect("insert_recursive must leave child populated");
                            old
                        }
                        Err(insert_idx) => {
                            let mut child_opt: Option<Box<Node>> = None;
                            let old = Self::insert_recursive(&mut child_opt, block_num, bp, level + 1);
                            // Safety: insert_recursive always populates an empty slot
                            children.insert(insert_idx, (byte_val, child_opt.expect("insert_recursive must populate child")));
                            old
                        }
                    };
                    // Update max_gen
                    if bp.birth_gen > *max_gen {
                        *max_gen = bp.birth_gen;
                    }
                    old
                }
            },
        }
    }

    /// Build a path of internal nodes from `level` down to a leaf at level 8.
    fn build_path(block_num: u64, bp: BlockPtr, start_level: usize) -> Box<Node> {
        if start_level == 7 {
            // Next level is 8 (the leaf level)
            let byte_val = key_byte(block_num, start_level);
            return Box::new(Node::Internal {
                max_gen: bp.birth_gen,
                children: smallvec::smallvec![(byte_val, Box::new(Node::Leaf(bp)))],
            });
        }

        let byte_val = key_byte(block_num, start_level);
        let child = Self::build_path(block_num, bp, start_level + 1);
        Box::new(Node::Internal {
            max_gen: bp.birth_gen,
            children: smallvec::smallvec![(byte_val, child)],
        })
    }

    /// Remove a block pointer. Returns the removed value if any.
    pub fn remove(&mut self, block_num: u64) -> Option<BlockPtr> {
        let old = Self::remove_recursive(&mut self.root, block_num, 0);
        if old.is_some() {
            self.len -= 1;
        }
        old
    }

    fn remove_recursive(
        slot: &mut Option<Box<Node>>,
        block_num: u64,
        level: usize,
    ) -> Option<BlockPtr> {
        let node = slot.as_mut()?;
        match node.as_mut() {
            Node::Leaf(bp) => {
                let old = *bp;
                *slot = None;
                Some(old)
            }
            Node::Internal { max_gen, children } => {
                let byte_val = key_byte(block_num, level);
                let idx = find_child(children, byte_val).ok()?;
                let child = &mut children[idx].1;
                let mut child_opt = Some(std::mem::replace(child, Box::new(Node::Leaf(BlockPtr::new([0; 32], 0, 0)))));
                let old = Self::remove_recursive(&mut child_opt, block_num, level + 1);
                if let Some(c) = child_opt {
                    *child = c;
                } else {
                    children.remove(idx);
                }
                // Clean up empty internal nodes
                if children.is_empty() {
                    *slot = None;
                } else {
                    // Recompute max_gen
                    *max_gen = children.iter().map(|(_, c)| c.max_gen()).max().unwrap_or(0);
                }
                old
            }
        }
    }

    /// Iterate all blocks changed since `since_gen`.
    /// Calls `f(block_num, &BlockPtr)` for each block with `birth_gen > since_gen`.
    /// Efficiently skips entire subtrees that haven't changed.
    pub fn changed_since(&self, since_gen: u64, mut f: impl FnMut(u64, &BlockPtr)) {
        if let Some(root) = &self.root {
            Self::changed_since_recursive(root, 0, 0, since_gen, &mut f);
        }
    }

    fn changed_since_recursive(
        node: &Node,
        block_prefix: u64,
        level: usize,
        since_gen: u64,
        f: &mut impl FnMut(u64, &BlockPtr),
    ) {
        // Skip entire subtree if nothing changed
        if node.max_gen() <= since_gen {
            return;
        }

        match node {
            Node::Leaf(bp) => {
                if bp.birth_gen > since_gen {
                    f(block_prefix, bp);
                }
            }
            Node::Internal { children, .. } => {
                for (byte_val, child) in children {
                    let child_prefix = block_prefix | ((*byte_val as u64) << (56 - level * 8));
                    Self::changed_since_recursive(child, child_prefix, level + 1, since_gen, f);
                }
            }
        }
    }
}

impl Default for PatriciaTree {
    fn default() -> Self {
        Self::new()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use caci_store::hash;

    fn make_bp(block_num: u64, generation: u64) -> BlockPtr {
        let data = block_num.to_le_bytes();
        BlockPtr::new(hash(&data), generation, 128 * 1024)
    }

    #[test]
    fn empty_tree() {
        let tree = PatriciaTree::new();
        assert_eq!(tree.len(), 0);
        assert!(tree.is_empty());
        assert!(tree.get(0).is_none());
        assert!(tree.get(u64::MAX).is_none());
    }

    #[test]
    fn insert_and_get() -> Result<(), Box<dyn std::error::Error>> {
        let mut tree = PatriciaTree::new();
        let bp = make_bp(42, 1);
        assert!(tree.insert(42, bp).is_none());
        assert_eq!(tree.len(), 1);

        let got = tree.get(42).ok_or("block 42 not found")?;
        assert_eq!(got.key, bp.key);
        assert_eq!(got.birth_gen, 1);
        Ok(())
    }

    #[test]
    fn insert_overwrite() -> Result<(), Box<dyn std::error::Error>> {
        let mut tree = PatriciaTree::new();
        let bp1 = make_bp(42, 1);
        let bp2 = make_bp(42, 2);
        tree.insert(42, bp1);
        let old = tree.insert(42, bp2).ok_or("expected previous value")?;
        assert_eq!(old.birth_gen, 1);
        assert_eq!(tree.len(), 1);
        assert_eq!(tree.get(42).ok_or("block 42 not found")?.birth_gen, 2);
        Ok(())
    }

    #[test]
    fn multiple_blocks() {
        let mut tree = PatriciaTree::new();
        for i in 0..1000 {
            tree.insert(i, make_bp(i, 1));
        }
        assert_eq!(tree.len(), 1000);
        for i in 0..1000 {
            assert!(tree.get(i).is_some(), "missing block {i}");
        }
        assert!(tree.get(1000).is_none());
    }

    #[test]
    fn sparse_blocks() {
        let mut tree = PatriciaTree::new();
        // Insert blocks at widely spaced addresses
        tree.insert(0, make_bp(0, 1));
        tree.insert(1_000_000, make_bp(1_000_000, 1));
        tree.insert(u64::MAX, make_bp(u64::MAX, 1));
        assert_eq!(tree.len(), 3);
        assert!(tree.get(0).is_some());
        assert!(tree.get(1_000_000).is_some());
        assert!(tree.get(u64::MAX).is_some());
        assert!(tree.get(1).is_none());
        assert!(tree.get(999_999).is_none());
    }

    #[test]
    fn remove() {
        let mut tree = PatriciaTree::new();
        tree.insert(42, make_bp(42, 1));
        tree.insert(43, make_bp(43, 1));
        assert_eq!(tree.len(), 2);

        let removed = tree.remove(42);
        assert!(removed.is_some());
        assert_eq!(tree.len(), 1);
        assert!(tree.get(42).is_none());
        assert!(tree.get(43).is_some());

        // Remove non-existent
        assert!(tree.remove(42).is_none());
        assert_eq!(tree.len(), 1);
    }

    #[test]
    fn changed_since() {
        let mut tree = PatriciaTree::new();
        // Gen 1: initial blocks
        for i in 0..10 {
            tree.insert(i, make_bp(i, 1));
        }
        // Gen 5: update some blocks
        tree.insert(3, make_bp(3, 5));
        tree.insert(7, make_bp(7, 5));

        // Find blocks changed since gen 1
        let mut changed = Vec::new();
        tree.changed_since(1, |block_num, _bp| {
            changed.push(block_num);
        });
        changed.sort();
        assert_eq!(changed, vec![3, 7]);

        // Find blocks changed since gen 0 (all of them)
        let mut all = Vec::new();
        tree.changed_since(0, |block_num, _bp| {
            all.push(block_num);
        });
        assert_eq!(all.len(), 10);

        // Find blocks changed since gen 5 (none)
        let mut none = Vec::new();
        tree.changed_since(5, |block_num, _bp| {
            none.push(block_num);
        });
        assert!(none.is_empty());
    }
}
