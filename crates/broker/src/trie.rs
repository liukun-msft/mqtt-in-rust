use mqtt_codec::{QoS, is_sys_topic};
use std::collections::HashMap;

/// Prefix tree (Trie) for MQTT topic filter subscriptions.
///
/// Supports exact levels, single-level wildcards (`+`), multi-level wildcards (`#`),
/// and MQTT 3.1.1 §4.7.2 `$`-prefixed system topic isolation.
#[derive(Debug, Default)]
pub struct TopicTrie {
    root: TrieNode,
}

#[derive(Debug, Default)]
struct TrieNode {
    children: HashMap<String, TrieNode>,
    plus: Option<Box<TrieNode>>,
    exact_subs: HashMap<String, QoS>,
    hash_subs: HashMap<String, QoS>,
}

impl TrieNode {
    fn is_empty(&self) -> bool {
        self.exact_subs.is_empty()
            && self.hash_subs.is_empty()
            && self.plus.is_none()
            && self.children.is_empty()
    }
}

impl TopicTrie {
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Inserts or updates a subscription for `client_id` on a validated `filter`.
    pub fn subscribe(&mut self, filter: &str, client_id: &str, qos: QoS) {
        let mut node = &mut self.root;
        for level in filter.split('/') {
            match level {
                "#" => {
                    node.hash_subs.insert(client_id.to_owned(), qos);
                    return;
                }
                "+" => {
                    node = node
                        .plus
                        .get_or_insert_with(|| Box::new(TrieNode::default()));
                }
                literal => {
                    node = node.children.entry(literal.to_owned()).or_default();
                }
            }
        }
        node.exact_subs.insert(client_id.to_owned(), qos);
    }

    /// Removes a subscription for `client_id` on `filter`, pruning empty trie nodes.
    /// Returns `true` if a subscription existed and was removed.
    pub fn unsubscribe(&mut self, filter: &str, client_id: &str) -> bool {
        let levels: Vec<&str> = filter.split('/').collect();
        remove_recursive(&mut self.root, &levels, client_id)
    }

    /// Finds all clients matching a validated `topic` name.
    ///
    /// If a client matches through multiple overlapping subscriptions, it is returned
    /// once with the highest granted QoS (MQTT 3.1.1 §3.3.5).
    #[must_use]
    pub fn matches(&self, topic: &str) -> HashMap<String, QoS> {
        let mut matched = HashMap::new();
        if topic.is_empty() {
            return matched;
        }
        let levels: Vec<&str> = topic.split('/').collect();
        let sys = is_sys_topic(topic);
        match_recursive(&self.root, &levels, 0, sys, &mut matched);
        matched
    }

    /// Returns true if no subscriptions are stored in the trie.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.root.is_empty()
    }
}

fn remove_recursive(node: &mut TrieNode, levels: &[&str], client_id: &str) -> bool {
    let Some((&first, rest)) = levels.split_first() else {
        return node.exact_subs.remove(client_id).is_some();
    };

    match first {
        "#" => node.hash_subs.remove(client_id).is_some(),
        "+" => {
            let Some(plus_node) = node.plus.as_mut() else {
                return false;
            };
            let removed = remove_recursive(plus_node, rest, client_id);
            if removed && plus_node.is_empty() {
                node.plus = None;
            }
            removed
        }
        literal => {
            let Some(child) = node.children.get_mut(literal) else {
                return false;
            };
            let removed = remove_recursive(child, rest, client_id);
            if removed && child.is_empty() {
                node.children.remove(literal);
            }
            removed
        }
    }
}

fn merge_subs(source: &HashMap<String, QoS>, dest: &mut HashMap<String, QoS>) {
    for (client_id, &qos) in source {
        dest.entry(client_id.clone())
            .and_modify(|existing| *existing = (*existing).max(qos))
            .or_insert(qos);
    }
}

fn match_recursive(
    node: &TrieNode,
    levels: &[&str],
    depth: usize,
    is_sys: bool,
    out: &mut HashMap<String, QoS>,
) {
    // MQTT 3.1.1 §4.7.2: leading '#' or '+' must NOT match '$'-prefixed topics.
    let allow_wildcards = !(depth == 0 && is_sys);

    if allow_wildcards {
        merge_subs(&node.hash_subs, out);
    }

    if depth == levels.len() {
        merge_subs(&node.exact_subs, out);
        return;
    }

    let current = levels[depth];

    if let Some(child) = node.children.get(current) {
        match_recursive(child, levels, depth + 1, is_sys, out);
    }

    if allow_wildcards && let Some(plus_node) = &node.plus {
        match_recursive(plus_node, levels, depth + 1, is_sys, out);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use mqtt_codec::topic_matches;

    #[test]
    fn exact_and_wildcard_matching() {
        let mut trie = TopicTrie::new();
        trie.subscribe("sensors/room1/temp", "c_exact", QoS::AtMostOnce);
        trie.subscribe("sensors/+/temp", "c_plus", QoS::AtLeastOnce);
        trie.subscribe("sensors/#", "c_hash", QoS::AtMostOnce);
        trie.subscribe("sport/tennis/player1/#", "c_parent", QoS::AtLeastOnce);

        let m = trie.matches("sensors/room1/temp");
        assert_eq!(m.len(), 3);
        assert_eq!(m.get("c_exact"), Some(&QoS::AtMostOnce));
        assert_eq!(m.get("c_plus"), Some(&QoS::AtLeastOnce));
        assert_eq!(m.get("c_hash"), Some(&QoS::AtMostOnce));

        // Parent level matching for '#'
        let m2 = trie.matches("sport/tennis/player1");
        assert_eq!(m2.get("c_parent"), Some(&QoS::AtLeastOnce));
        assert_eq!(m2.len(), 1);

        let m3 = trie.matches("sport/tennis/player1/score/wimbledon");
        assert_eq!(m3.get("c_parent"), Some(&QoS::AtLeastOnce));
    }

    #[test]
    fn overlapping_subscriptions_choose_max_qos() {
        let mut trie = TopicTrie::new();
        trie.subscribe("a/+/c", "client1", QoS::AtMostOnce);
        trie.subscribe("a/#", "client1", QoS::AtLeastOnce);
        trie.subscribe("a/b/c", "client1", QoS::AtMostOnce);

        let m = trie.matches("a/b/c");
        assert_eq!(m.len(), 1);
        assert_eq!(m.get("client1"), Some(&QoS::AtLeastOnce));
    }

    #[test]
    fn sys_topic_isolation() {
        let mut trie = TopicTrie::new();
        trie.subscribe("#", "c_all", QoS::AtMostOnce);
        trie.subscribe("+/broker/uptime", "c_plus_root", QoS::AtMostOnce);
        trie.subscribe("$SYS/#", "c_sys_hash", QoS::AtLeastOnce);
        trie.subscribe("$SYS/+/uptime", "c_sys_plus", QoS::AtMostOnce);

        let m = trie.matches("$SYS/broker/uptime");
        assert!(!m.contains_key("c_all"));
        assert!(!m.contains_key("c_plus_root"));
        assert_eq!(m.get("c_sys_hash"), Some(&QoS::AtLeastOnce));
        assert_eq!(m.get("c_sys_plus"), Some(&QoS::AtMostOnce));

        // '$' not at first char IS matched by '#'
        let m2 = trie.matches("normal/$sub");
        assert!(m2.contains_key("c_all"));
    }

    #[test]
    fn leading_trailing_and_empty_levels() {
        let mut trie = TopicTrie::new();
        trie.subscribe("+", "c_plus", QoS::AtMostOnce);
        trie.subscribe("/+", "c_slash_plus", QoS::AtMostOnce);
        trie.subscribe("+/+", "c_two_plus", QoS::AtMostOnce);
        trie.subscribe("/#", "c_slash_hash", QoS::AtMostOnce);

        let m_slash = trie.matches("/");
        assert!(!m_slash.contains_key("c_plus"));
        assert!(m_slash.contains_key("c_slash_plus"));
        assert!(m_slash.contains_key("c_two_plus"));
        assert!(m_slash.contains_key("c_slash_hash"));

        let m_finance = trie.matches("/finance");
        assert!(!m_finance.contains_key("c_plus"));
        assert!(m_finance.contains_key("c_slash_plus"));
        assert!(m_finance.contains_key("c_two_plus"));
        assert!(m_finance.contains_key("c_slash_hash"));

        let m_plain = trie.matches("finance");
        assert!(m_plain.contains_key("c_plus"));
        assert!(!m_plain.contains_key("c_slash_plus"));
        assert!(!m_plain.contains_key("c_two_plus"));
        assert!(!m_plain.contains_key("c_slash_hash"));
    }

    #[test]
    fn unsubscribe_prunes_empty_branches() {
        let mut trie = TopicTrie::new();
        trie.subscribe("a/b/c", "c1", QoS::AtMostOnce);
        trie.subscribe("a/+/c", "c1", QoS::AtLeastOnce);
        trie.subscribe("a/#", "c1", QoS::AtMostOnce);

        assert!(trie.unsubscribe("a/b/c", "c1"));
        assert!(!trie.unsubscribe("a/b/c", "c1"));
        assert!(trie.unsubscribe("a/+/c", "c1"));
        assert!(trie.unsubscribe("a/#", "c1"));
        assert!(trie.is_empty());
    }

    #[test]
    fn cross_check_trie_against_reference_matcher() {
        let filters = [
            "#",
            "+",
            "+/+",
            "/+",
            "/#",
            "/",
            "a",
            "a/",
            "/a",
            "a/#",
            "a/+/c",
            "a/b/#",
            "a/b/c",
            "+/b/+",
            "$SYS/#",
            "$SYS/+/clients",
            "+/broker/clients",
        ];
        let topics = [
            "/",
            "a",
            "a/",
            "/a",
            "a/b",
            "a/b/",
            "a/b/c",
            "a/b/c/d",
            "x/b/y",
            "/finance",
            "$SYS",
            "$SYS/broker/clients",
            "$SYS/broker/uptime",
            "a/$SYS",
        ];

        for filter in filters {
            let mut trie = TopicTrie::new();
            trie.subscribe(filter, "c", QoS::AtLeastOnce);
            for topic in topics {
                let trie_hit = trie.matches(topic).contains_key("c");
                let ref_hit = topic_matches(filter, topic);
                assert_eq!(
                    trie_hit, ref_hit,
                    "mismatch for filter={filter:?}, topic={topic:?}"
                );
            }
        }
    }
}
