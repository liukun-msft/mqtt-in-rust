use mqtt_codec::{parse_shared_filter, topic_matches, validate_topic_filter};
use serde::{Deserialize, Serialize};
use std::collections::HashMap;

/// Per-user publish and subscribe topic filter allowlists.
#[derive(Debug, Clone, Default, Serialize, Deserialize, PartialEq, Eq)]
pub struct AclUserRule {
    /// Topic filters this user is permitted to publish to.
    #[serde(default)]
    pub publish: Vec<String>,
    /// Topic filters this user is permitted to subscribe to.
    #[serde(default)]
    pub subscribe: Vec<String>,
}

/// Topic-level Access Control List engine.
///
/// When `is_empty()` is true, all publish/subscribe operations are permitted
/// (zero-config dev default). Once at least one ACL rule is configured,
/// only explicitly permitted topics are allowed (with an optional `"*"` fallback rule).
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Acl {
    rules: HashMap<String, AclUserRule>,
}

impl Acl {
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Inserts or replaces the ACL rule for `username` (use `"*"` as default fallback).
    pub fn add_rule(
        &mut self,
        username: impl Into<String>,
        rule: AclUserRule,
    ) -> Result<(), mqtt_codec::CodecError> {
        for f in rule.publish.iter().chain(rule.subscribe.iter()) {
            validate_topic_filter(f)?;
        }
        self.rules.insert(username.into(), rule);
        Ok(())
    }

    /// Returns true if no ACL rules are configured (open access).
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.rules.is_empty()
    }

    fn rule_for(&self, username: Option<&str>) -> Option<&AclUserRule> {
        if let Some(user) = username
            && let Some(rule) = self.rules.get(user)
        {
            return Some(rule);
        }
        self.rules.get("*")
    }

    /// Checks whether `username` is allowed to publish to `topic`.
    #[must_use]
    pub fn can_publish(&self, username: Option<&str>, topic: &str) -> bool {
        if self.rules.is_empty() {
            return true;
        }
        let Some(rule) = self.rule_for(username) else {
            return false;
        };
        rule.publish
            .iter()
            .any(|allowed| topic_matches(allowed, topic))
    }

    /// Checks whether `username` is allowed to subscribe to `filter`.
    ///
    /// Unwraps `$share/{group}/{filter}` before checking against allowed patterns.
    #[must_use]
    pub fn can_subscribe(&self, username: Option<&str>, filter: &str) -> bool {
        if self.rules.is_empty() {
            return true;
        }
        let Some(rule) = self.rule_for(username) else {
            return false;
        };
        let requested = match parse_shared_filter(filter) {
            Some((_, underlying)) => underlying,
            None => filter,
        };
        rule.subscribe
            .iter()
            .any(|allowed| filter_subsumes(allowed, requested))
    }
}

/// Returns true if `allowed` filter covers every topic matched by `requested` filter.
///
/// Examples:
/// - `sensors/#` subsumes `sensors/room1/temp`, `sensors/+/temp`, and `sensors/#`
/// - `sensors/+/temp` subsumes `sensors/room1/temp` and `sensors/+/temp`, but NOT `sensors/#`
fn filter_subsumes(allowed: &str, requested: &str) -> bool {
    if allowed == requested {
        return true;
    }
    // `$SYS` topics are never subsumed by a leading wildcard.
    if requested.starts_with('$') && (allowed.starts_with('#') || allowed.starts_with('+')) {
        return false;
    }

    let mut a_levels = allowed.split('/');
    let mut r_levels = requested.split('/');

    loop {
        match (a_levels.next(), r_levels.next()) {
            (Some("#"), _) => return true,
            (Some("+"), Some("#")) => return false,
            (Some("+"), Some(_)) => continue,
            (Some(a), Some(r)) if a == r => continue,
            (None, None) => return true,
            _ => return false,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn empty_acl_allows_all() {
        let acl = Acl::new();
        assert!(acl.can_publish(None, "anything/here"));
        assert!(acl.can_subscribe(None, "#"));
    }

    #[test]
    fn user_specific_and_wildcard_fallback_rules() {
        let mut acl = Acl::new();
        acl.add_rule(
            "sensor",
            AclUserRule {
                publish: vec!["sensors/+/temp".into()],
                subscribe: vec!["commands/sensor/#".into()],
            },
        )
        .unwrap();
        acl.add_rule(
            "*",
            AclUserRule {
                publish: vec![],
                subscribe: vec!["public/#".into()],
            },
        )
        .unwrap();

        assert!(acl.can_publish(Some("sensor"), "sensors/room1/temp"));
        assert!(!acl.can_publish(Some("sensor"), "sensors/room1/humidity"));
        assert!(acl.can_subscribe(Some("sensor"), "commands/sensor/reboot"));
        assert!(acl.can_subscribe(Some("sensor"), "$share/workers/commands/sensor/+"));
        assert!(!acl.can_subscribe(Some("sensor"), "#"));

        // Unknown user falls back to "*" rule
        assert!(!acl.can_publish(Some("guest"), "public/chat"));
        assert!(acl.can_subscribe(Some("guest"), "public/news/+"));
        assert!(!acl.can_subscribe(Some("guest"), "$SYS/#"));
    }
}
