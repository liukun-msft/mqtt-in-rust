use crate::error::CodecError;

/// Validates an MQTT Topic Name (used in PUBLISH and Will Topic).
///
/// Rules (MQTT 3.1.1 §4.7):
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
/// Rules (MQTT 3.1.1 §4.7):
/// - Must be at least 1 byte and at most 65,535 UTF-8 bytes
/// - Must not contain NUL (`'\0'`)
/// - Multi-level wildcard `'#'` must occupy an entire level on its own and
///   must be the last level of the filter
/// - Single-level wildcard `'+'` must occupy an entire level on its own
pub fn validate_topic_filter(filter: &str) -> Result<(), CodecError> {
    if filter.is_empty() || filter.len() > u16::MAX as usize || filter.contains('\0') {
        return Err(CodecError::InvalidTopicFilter(filter.to_owned()));
    }

    let mut levels = filter.split('/').peekable();
    while let Some(level) = levels.next() {
        let is_last = levels.peek().is_none();
        if level.contains('#') && (level != "#" || !is_last) {
            return Err(CodecError::InvalidTopicFilter(filter.to_owned()));
        }
        if level.contains('+') && level != "+" {
            return Err(CodecError::InvalidTopicFilter(filter.to_owned()));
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
/// according to MQTT 3.1.1 §4.7 (including §4.7.2 `$` system-topic rules).
#[must_use]
pub fn topic_matches(filter: &str, topic: &str) -> bool {
    if filter.is_empty() || topic.is_empty() {
        return false;
    }

    // MQTT 3.1.1 §4.7.2: Topics starting with '$' MUST NOT match filters
    // starting with a wildcard ('#' or '+').
    if is_sys_topic(topic) && (filter.starts_with('#') || filter.starts_with('+')) {
        return false;
    }

    let mut filter_levels = filter.split('/');
    let mut topic_levels = topic.split('/');

    loop {
        match (filter_levels.next(), topic_levels.next()) {
            (Some("#"), _) => return true,
            (Some("+"), Some(_)) => continue,
            (Some(f), Some(t)) if f == t => continue,
            (None, None) => return true,
            (Some(_), Some(_)) | (None, Some(_)) => return false,
            (Some(_), None) => {
                // Only valid if the remaining filter level is `#`, already handled above.
                return false;
            }
        }
    }
}
