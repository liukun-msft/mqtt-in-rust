use mqtt_codec::{QoS, is_sys_topic, parse_shared_filter};
use std::collections::HashMap;

/// Per-subscription metadata stored in the `TopicTrie`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SubscriptionEntry {
    pub qos: QoS,
    pub no_local: bool,
    pub retain_as_published: bool,
    pub subscription_id: Option<u32>,
}

impl SubscriptionEntry {
    #[must_use]
    pub const fn new(qos: QoS) -> Self {
        Self {
            qos,
            no_local: false,
            retain_as_published: false,
            subscription_id: None,
        }
    }
}

/// Aggregated match metadata for a single client on a published topic.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MatchedSub {
    pub qos: QoS,
    pub no_local: bool,
    pub retain_as_published: bool,
    pub subscription_ids: Vec<u32>,
}

impl MatchedSub {
    fn from_entry(entry: SubscriptionEntry) -> Self {
        let mut subscription_ids = Vec::new();
        if let Some(id) = entry.subscription_id {
            subscription_ids.push(id);
        }
        Self {
            qos: entry.qos,
            no_local: entry.no_local,
            retain_as_published: entry.retain_as_published,
            subscription_ids,
        }
    }

    fn merge(&mut self, entry: SubscriptionEntry) {
        self.qos = self.qos.max(entry.qos);
        // Only suppress local delivery if ALL matching subscriptions requested no_local.
        self.no_local = self.no_local && entry.no_local;
        self.retain_as_published = self.retain_as_published || entry.retain_as_published;
        if let Some(id) = entry.subscription_id
            && !self.subscription_ids.contains(&id)
        {
            self.subscription_ids.push(id);
        }
    }
}

/// Result of matching a topic against the `TopicTrie`.
#[derive(Debug, Default)]
pub struct MatchResult {
    /// Direct (non-shared) subscribers: `client_id -> MatchedSub`.
    pub direct: HashMap<String, MatchedSub>,
    /// Shared subscription groups: `share_group -> (client_id -> MatchedSub)`.
    pub shared: HashMap<String, HashMap<String, MatchedSub>>,
}

/// Prefix tree (Trie) for MQTT topic filter subscriptions.
///
/// Supports exact levels, single-level wildcards (`+`), multi-level wildcards (`#`),
/// MQTT §4.7.2 `$`-prefixed system topic isolation, and MQTT 5.0 Shared Subscriptions
/// (`$share/{ShareName}/{filter}`).
#[derive(Debug, Default)]
pub struct TopicTrie {
    root: TrieNode,
}

#[derive(Debug, Default)]
struct TrieNode {
    children: HashMap<String, TrieNode>,
    plus: Option<Box<TrieNode>>,
    exact_subs: HashMap<String, SubscriptionEntry>,
    hash_subs: HashMap<String, SubscriptionEntry>,
    shared_exact: HashMap<String, HashMap<String, SubscriptionEntry>>,
    shared_hash: HashMap<String, HashMap<String, SubscriptionEntry>>,
}

impl TrieNode {
    fn is_empty(&self) -> bool {
        self.exact_subs.is_empty()
            && self.hash_subs.is_empty()
            && self.shared_exact.is_empty()
            && self.shared_hash.is_empty()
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
        self.subscribe_with_entry(filter, client_id, SubscriptionEntry::new(qos));
    }

    /// Inserts or updates a subscription (plain or `$share/{group}/{filter}`) with full options.
    pub fn subscribe_with_entry(
        &mut self,
        filter: &str,
        client_id: &str,
        entry: SubscriptionEntry,
    ) {
        let (share_group, effective_filter) = match parse_shared_filter(filter) {
            Some((group, underlying)) => (Some(group), underlying),
            None => (None, filter),
        };

        let mut node = &mut self.root;
        for level in effective_filter.split('/') {
            match level {
                "#" => {
                    if let Some(group) = share_group {
                        node.shared_hash
                            .entry(group.to_owned())
                            .or_default()
                            .insert(client_id.to_owned(), entry);
                    } else {
                        node.hash_subs.insert(client_id.to_owned(), entry);
                    }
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

        if let Some(group) = share_group {
            node.shared_exact
                .entry(group.to_owned())
                .or_default()
                .insert(client_id.to_owned(), entry);
        } else {
            node.exact_subs.insert(client_id.to_owned(), entry);
        }
    }

    /// Removes a subscription for `client_id` on `filter`, pruning empty trie nodes.
    /// Returns `true` if a subscription existed and was removed.
    pub fn unsubscribe(&mut self, filter: &str, client_id: &str) -> bool {
        let (share_group, effective_filter) = match parse_shared_filter(filter) {
            Some((group, underlying)) => (Some(group), underlying),
            None => (None, filter),
        };
        let levels: Vec<&str> = effective_filter.split('/').collect();
        remove_recursive(&mut self.root, &levels, share_group, client_id)
    }

    /// Matches all direct and shared subscriptions for a validated `topic` name.
    #[must_use]
    pub fn match_all(&self, topic: &str) -> MatchResult {
        let mut result = MatchResult::default();
        if topic.is_empty() {
            return result;
        }
        let levels: Vec<&str> = topic.split('/').collect();
        let sys = is_sys_topic(topic);
        match_recursive(&self.root, &levels, 0, sys, &mut result);
        result
    }

    /// Finds all direct clients matching a validated `topic` name.
    #[must_use]
    pub fn matches(&self, topic: &str) -> HashMap<String, QoS> {
        self.match_all(topic)
            .direct
            .into_iter()
            .map(|(id, m)| (id, m.qos))
            .collect()
    }

    /// Returns true if no subscriptions are stored in the trie.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.root.is_empty()
    }
}

fn remove_shared(
    map: &mut HashMap<String, HashMap<String, SubscriptionEntry>>,
    group: &str,
    client_id: &str,
) -> bool {
    let Some(members) = map.get_mut(group) else {
        return false;
    };
    let removed = members.remove(client_id).is_some();
    if removed && members.is_empty() {
        map.remove(group);
    }
    removed
}

fn remove_recursive(
    node: &mut TrieNode,
    levels: &[&str],
    share_group: Option<&str>,
    client_id: &str,
) -> bool {
    let Some((&first, rest)) = levels.split_first() else {
        return match share_group {
            Some(group) => remove_shared(&mut node.shared_exact, group, client_id),
            None => node.exact_subs.remove(client_id).is_some(),
        };
    };

    match first {
        "#" => match share_group {
            Some(group) => remove_shared(&mut node.shared_hash, group, client_id),
            None => node.hash_subs.remove(client_id).is_some(),
        },
        "+" => {
            let Some(plus_node) = node.plus.as_mut() else {
                return false;
            };
            let removed = remove_recursive(plus_node, rest, share_group, client_id);
            if removed && plus_node.is_empty() {
                node.plus = None;
            }
            removed
        }
        literal => {
            let Some(child) = node.children.get_mut(literal) else {
                return false;
            };
            let removed = remove_recursive(child, rest, share_group, client_id);
            if removed && child.is_empty() {
                node.children.remove(literal);
            }
            removed
        }
    }
}

fn merge_direct(
    source: &HashMap<String, SubscriptionEntry>,
    dest: &mut HashMap<String, MatchedSub>,
) {
    for (client_id, &entry) in source {
        dest.entry(client_id.clone())
            .and_modify(|existing| existing.merge(entry))
            .or_insert_with(|| MatchedSub::from_entry(entry));
    }
}

fn merge_shared(
    source: &HashMap<String, HashMap<String, SubscriptionEntry>>,
    dest: &mut HashMap<String, HashMap<String, MatchedSub>>,
) {
    for (group, members) in source {
        let group_dest = dest.entry(group.clone()).or_default();
        merge_direct(members, group_dest);
    }
}

fn match_recursive(
    node: &TrieNode,
    levels: &[&str],
    depth: usize,
    is_sys: bool,
    out: &mut MatchResult,
) {
    // MQTT §4.7.2: leading '#' or '+' must NOT match '$'-prefixed topics.
    let allow_wildcards = !(depth == 0 && is_sys);

    if allow_wildcards {
        merge_direct(&node.hash_subs, &mut out.direct);
        merge_shared(&node.shared_hash, &mut out.shared);
    }

    if depth == levels.len() {
        merge_direct(&node.exact_subs, &mut out.direct);
        merge_shared(&node.shared_exact, &mut out.shared);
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
