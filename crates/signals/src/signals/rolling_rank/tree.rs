//! AVL multiset with subtree sample counts for rank and selection.
//! Inputs are finite. Numeric comparisons group equal values, including ±0.

#[derive(Default, Clone, Copy)]
struct Node {
    key: f64,
    copies: usize,
    count: usize,
    height: usize,
    children: [usize; 2],
}

const LEFT: usize = 0;
const RIGHT: usize = 1;

pub(super) struct Tree {
    // Index zero is the empty subtree with count and height zero. Indices
    // stay valid across Vec growth. Evicted nodes are reused on insertion.
    nodes: Vec<Node>,
    free: Vec<usize>,
    root: usize,
}

impl Tree {
    pub(super) fn new() -> Self {
        Self {
            nodes: vec![Node::default()],
            free: Vec::new(),
            root: 0,
        }
    }

    pub(super) fn clear(&mut self) {
        self.nodes.truncate(1);
        self.free.clear();
        self.root = 0;
    }

    fn allocate(&mut self, key: f64) -> usize {
        let node = Node {
            key,
            copies: 1,
            count: 1,
            height: 1,
            children: [0; 2],
        };
        if let Some(i) = self.free.pop() {
            self.nodes[i] = node;
            i
        } else {
            self.nodes.push(node);
            self.nodes.len() - 1
        }
    }

    fn refresh(&mut self, i: usize) {
        let [l, r] = self.nodes[i].children;
        self.nodes[i].height = 1 + self.nodes[l].height.max(self.nodes[r].height);
        self.nodes[i].count = self.nodes[l].count + self.nodes[r].count + self.nodes[i].copies;
    }

    // Promote the child on the given side, moving its inner subtree to i.
    fn rotate(&mut self, i: usize, side: usize) -> usize {
        let child = self.nodes[i].children[side];
        self.nodes[i].children[side] = self.nodes[child].children[1 - side];
        self.nodes[child].children[1 - side] = i;
        self.refresh(i);
        self.refresh(child);
        child
    }

    fn balance(&mut self, i: usize) -> usize {
        let [l, r] = self.nodes[i].children;
        let lh = self.nodes[l].height;
        let rh = self.nodes[r].height;
        if lh.abs_diff(rh) <= 1 {
            self.refresh(i);
            return i;
        }
        let side = if lh > rh { LEFT } else { RIGHT };
        let child = self.nodes[i].children[side];
        let grandchildren = self.nodes[child].children;
        if self.nodes[grandchildren[side]].height < self.nodes[grandchildren[1 - side]].height {
            self.nodes[i].children[side] = self.rotate(child, 1 - side);
        }
        self.rotate(i, side)
    }

    pub(super) fn insert(&mut self, key: f64) {
        self.root = self.insert_at(self.root, key);
    }

    fn insert_at(&mut self, i: usize, key: f64) -> usize {
        if i == 0 {
            return self.allocate(key);
        }
        if key == self.nodes[i].key {
            self.nodes[i].copies += 1;
            self.nodes[i].count += 1;
            return i;
        }
        let side = usize::from(key > self.nodes[i].key);
        self.nodes[i].children[side] = self.insert_at(self.nodes[i].children[side], key);
        self.balance(i)
    }

    pub(super) fn remove(&mut self, key: f64) {
        self.root = self.remove_at(self.root, key);
    }

    fn remove_at(&mut self, i: usize, key: f64) -> usize {
        assert_ne!(i, 0, "evicted observation must be present");
        if key != self.nodes[i].key {
            let side = usize::from(key > self.nodes[i].key);
            self.nodes[i].children[side] = self.remove_at(self.nodes[i].children[side], key);
            return self.balance(i);
        }
        if self.nodes[i].copies > 1 {
            self.nodes[i].copies -= 1;
            self.nodes[i].count -= 1;
            return i;
        }
        let [l, r] = self.nodes[i].children;
        self.free.push(i);
        if l == 0 {
            return r;
        }
        if r == 0 {
            return l;
        }
        // Move the successor with all of its duplicates as one node.
        let (successor, rest) = self.detach_min(r);
        self.nodes[successor].children = [l, rest];
        self.balance(successor)
    }

    fn detach_min(&mut self, i: usize) -> (usize, usize) {
        let [l, r] = self.nodes[i].children;
        if l == 0 {
            return (i, r);
        }
        let (min, rest) = self.detach_min(l);
        self.nodes[i].children[LEFT] = rest;
        (min, self.balance(i))
    }

    pub(super) fn select(&self, mut position: usize) -> f64 {
        let mut i = self.root;
        while i != 0 {
            let node = &self.nodes[i];
            let [l, r] = node.children;
            let smaller = self.nodes[l].count;
            if position < smaller {
                i = l;
            } else if position < smaller + node.copies {
                return node.key;
            } else {
                position -= smaller + node.copies;
                i = r;
            }
        }
        unreachable!("position outside the window")
    }

    pub(super) fn bounds(&self, key: f64) -> (usize, usize) {
        let mut i = self.root;
        let mut offset = 0;
        while i != 0 {
            let node = &self.nodes[i];
            let [l, r] = node.children;
            if key < node.key {
                i = l;
            } else {
                offset += self.nodes[l].count;
                if key == node.key {
                    return (offset, offset + node.copies - 1);
                }
                offset += node.copies;
                i = r;
            }
        }
        unreachable!("latest observation must be present")
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn check(tree: &Tree, i: usize, low: f64, high: f64) -> (usize, usize) {
        if i == 0 {
            return (0, 0);
        }
        let node = &tree.nodes[i];
        assert!(low < node.key && node.key < high);
        assert!(node.copies > 0);
        let (lh, lc) = check(tree, node.children[LEFT], low, node.key);
        let (rh, rc) = check(tree, node.children[RIGHT], node.key, high);
        assert!(lh.abs_diff(rh) <= 1);
        assert_eq!(node.height, 1 + lh.max(rh));
        assert_eq!(node.count, lc + rc + node.copies);
        (node.height, node.count)
    }

    #[test]
    fn rotations_and_recycling_preserve_subtree_counts() {
        let mut tree = Tree::new();
        for round in 0..4 {
            for i in 0..512 {
                let key = if round % 2 == 0 { i } else { 511 - i };
                tree.insert(key as f64);
                if key % 3 == 0 {
                    tree.insert(key as f64);
                }
            }
            assert_eq!(tree.nodes.len(), 513);
            for i in 0..512 {
                let key = i * 173 % 512;
                tree.remove(key as f64);
                if key % 3 == 0 {
                    tree.remove(key as f64);
                }
                check(&tree, tree.root, f64::NEG_INFINITY, f64::INFINITY);
            }
            assert_eq!(tree.root, 0);
        }
    }
}
