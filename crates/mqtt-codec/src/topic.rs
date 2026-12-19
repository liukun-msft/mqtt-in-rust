use crate::error::CodecError;

/// Prefix for MQTT 5.0 Shared Subscriptions (§4.8.2).
pub const SHARED_SUBSCRIPTION_PREFIX: &str = "$share/";

/// Parses an MQTT 5.0 Shared Subscription filter `$share/{ShareName}/{filter}`.
///
/// Returns `Some((share_group, underlying_filter))` if `filter` starts with `$share/`
/// and is syntactically valid; returns `None` if it is not a shared subscription or is malformed.
#[must_use]
pub fn parse_shared_filter(filter: &str) -> Option<(&str, &str)> {
    let rest = filter.strip_prefix(SHARED_SUBSCRIPTION_PREFIX)?;
    let (group, underlying) = rest.split_once('/')?;
    if group.is_empty() || group.contains('+') || group.contains('#') || underlying.is_empty() {
        return None;
    }
    Some((group, underlying))
}

/// Validates an MQTT Topic Name (used in PUBLISH and Will Topic).
///
/// Rules (MQTT 3.1.1 §4.7 & 5.0 §4.7):
/// - Must be at least 1 byte and at most 65,535 UTF-8 bytes
/// - Must not contain NUL (`'\0'`)
/// - Must not contain wildcard characters `'+'` or `'#'`
pub fn validate_topic_name(topic: &str) -> Result<(), CodecError> {
    if topic.is_empty()
        || topic.len() > u16::MAX as usize
        || topic.contains('\0')
        || topic.contains('+')
        || topic.contains('#')
    {
        return Err(CodecError::InvalidTopicName(topic.to_owned()));
    }
    Ok(())
}

/// Validates an MQTT Topic Filter (used in SUBSCRIBE and UNSUBSCRIBE).
///
/// Supports standard filters as well as MQTT 5.0 Shared Subscriptions
/// (`$share/{ShareName}/{filter}`).
pub fn validate_topic_filter(filter: &str) -> Result<(), CodecError> {
    if filter.is_empty() || filter.len() > u16::MAX as usize || filter.contains('\0') {
        return Err(CodecError::InvalidTopicFilter(filter.to_owned()));
    }

    let target = if filter.starts_with(SHARED_SUBSCRIPTION_PREFIX) {
        let Some((_group, underlying)) = parse_shared_filter(filter) else {
            return Err(CodecError::InvalidTopicFilter(filter.to_owned()));
        };
        underlying
    } else {
        filter
    };

    validate_plain_topic_filter(target, filter)
}

fn validate_plain_topic_filter(target: &str, original: &str) -> Result<(), CodecError> {
    if target.is_empty() {
        return Err(CodecError::InvalidTopicFilter(original.to_owned()));
    }
    let mut levels = target.split('/').peekable();
    while let Some(level) = levels.next() {
        let is_last = levels.peek().is_none();
        if level.contains('#') && (level != "#" || !is_last) {
            return Err(CodecError::InvalidTopicFilter(original.to_owned()));
        }
        if level.contains('+') && level != "+" {
            return Err(CodecError::InvalidTopicFilter(original.to_owned()));
        }
    }
    Ok(())
}

/// Returns true if the topic begins with `'$'` (e.g. `$SYS/...`).
#[must_use]
pub fn is_sys_topic(topic: &str) -> bool {
    topic.starts_with('$')
}

/// Matches a validated MQTT Topic Filter against a validated MQTT Topic Name
/// according to MQTT 3.1.1 §4.7 / 5.0 §4.7 (including `$` system-topic rules
/// and `$share/{group}/{filter}` unwrapping).
#[must_use]
pub fn topic_matches(filter: &str, topic: &str) -> bool {
    if filter.is_empty() || topic.is_empty() {
        return false;
    }

    let effective_filter = match parse_shared_filter(filter) {
        Some((_, underlying)) => underlying,
        None if filter.starts_with(SHARED_SUBSCRIPTION_PREFIX) => return false,
        None => filter,
    };

    // MQTT §4.7.2: Topics starting with '$' MUST NOT match filters
    // starting with a wildcard ('#' or '+').
    if is_sys_topic(topic)
        && (effective_filter.starts_with('#') || effective_filter.starts_with('+'))
    {
        return false;
    }

    let mut filter_levels = effective_filter.split('/');
    let mut topic_levels = topic.split('/');

    loop {
        match (filter_levels.next(), topic_levels.next()) {
            (Some("#"), _) => return true,
            (Some("+"), Some(_)) => continue,
            (Some(f), Some(t)) if f == t => continue,
            (None, None) => return true,
            (Some(_), Some(_)) | (None, Some(_)) | (Some(_), None) => return false,
        }
    }
}
