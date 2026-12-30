// Added by qbt-rs (https://github.com/linyisin/qbt-rs), 2026-12-29.
// Licensed under Apache-2.0 like the rest of rqbit.

use std::{
    collections::{HashMap, VecDeque},
    hash::Hash,
};

/// A queue that gives every key its turn, whatever the others have waiting. The items of one key
/// stay in order.
pub(crate) struct FairQueue<K, T> {
    /// Never has empty queues.
    items: HashMap<K, VecDeque<T>>,
    /// The keys in `items`, the next one first.
    turns: VecDeque<K>,
}

impl<K, T> Default for FairQueue<K, T> {
    fn default() -> Self {
        Self {
            items: HashMap::new(),
            turns: VecDeque::new(),
        }
    }
}

impl<K: Copy + Eq + Hash, T> FairQueue<K, T> {
    pub fn is_empty(&self) -> bool {
        self.turns.is_empty()
    }

    pub fn push(&mut self, key: K, item: T) {
        let queue = self.items.entry(key).or_default();
        if queue.is_empty() {
            self.turns.push_back(key);
        }
        queue.push_back(item);
    }

    pub fn pop(&mut self) -> Option<(K, T)> {
        let key = self.turns.pop_front()?;
        let queue = self.items.get_mut(&key)?;
        let item = queue.pop_front()?;
        if queue.is_empty() {
            self.items.remove(&key);
        } else {
            self.turns.push_back(key);
        }
        Some((key, item))
    }
}

#[cfg(test)]
mod tests {
    use super::FairQueue;

    #[test]
    fn test_keys_take_turns() {
        let mut q = FairQueue::default();
        for i in 0..4 {
            q.push('a', i);
        }
        q.push('b', 10);
        assert_eq!(q.pop(), Some(('a', 0)));
        q.push('c', 20);
        q.push('b', 11);
        let rest: Vec<_> = std::iter::from_fn(|| q.pop()).collect();
        assert_eq!(
            rest,
            [
                ('b', 10),
                ('a', 1),
                ('c', 20),
                ('b', 11),
                ('a', 2),
                ('a', 3)
            ]
        );
        assert!(q.is_empty() && q.items.is_empty());
    }
}
