//! Tool exchange ownership in the original Message History.

use std::{collections::HashSet, hash::Hash, io};

use rig::{
    conversation::Conversation,
    message::{AssistantContent, Message, UserContent},
};

#[derive(Clone, Copy, Debug, Eq, Hash, PartialEq)]
pub(super) struct Part<K> {
    pub(super) message: K,
    pub(super) index: usize,
}

pub(super) struct Exchange<K> {
    pub(super) call: Part<K>,
    pub(super) result: Part<K>,
}

/// Match occurrences in the full sequence before editing or selecting entries.
/// The provider's call ID can repeat, even inside a single assistant message.
pub(super) fn exchanges<'a, K: Copy>(
    messages: impl IntoIterator<Item = (K, &'a Message)>,
) -> Vec<Exchange<K>> {
    let mut pairs = Vec::new();
    let mut messages = messages
        .into_iter()
        .filter(|(_, message)| match message {
            Message::System { content } => !content.trim().is_empty(),
            Message::User { content } => content.iter().any(|part| !blank_text(part)),
            Message::Assistant(_) => true,
        })
        .peekable();
    while let Some((call_message, Message::Assistant(reply))) = messages.find(|(_, message)| {
        matches!(message, Message::Assistant(reply) if !reply.stop.as_ref().is_some_and(|stop| stop.is_failure()))
    }) {
        let mut waiting: Vec<_> = reply
            .content
            .iter()
            .enumerate()
            .filter_map(|(index, part)| match part {
                AssistantContent::ToolCall(call) => Some((index, &call.id)),
                _ => None,
            })
            .collect();
        while !waiting.is_empty() {
            match messages.peek() {
                None | Some((_, Message::Assistant(_))) => break,
                Some((_, Message::System { .. })) => {
                    messages.next();
                }
                Some((_, Message::User { .. })) => {
                    let before = pairs.len();
                    let mut has_input = false;
                    while let Some((message, parts)) = messages.peek().and_then(|(id, message)| {
                        match message {
                            Message::User { content } => Some((*id, content)),
                            _ => None,
                        }
                    }) {
                        messages.next();
                        for (index, part) in parts.iter().enumerate() {
                            match part {
                                UserContent::ToolResult(result) => {
                                    if let Some(call) = waiting.iter().position(|(_, id)| **id == result.call) {
                                        let (call_index, _) = waiting.remove(call);
                                        pairs.push(Exchange {
                                            call: Part { message: call_message, index: call_index },
                                            result: Part { message, index },
                                        });
                                    }
                                }
                                part => has_input |= !blank_text(part),
                            }
                        }
                    }
                    // Rig groups adjacent user messages before replay. A group with
                    // no recognized answer or with user input closes this exchange.
                    if has_input || pairs.len() == before {
                        break;
                    }
                }
            }
        }
    }
    pairs
}

pub(super) fn validate(history: &Conversation) -> io::Result<()> {
    let messages = || history.entries().map(|entry| (entry.id, entry.message));
    let answers: HashSet<_> = exchanges(messages())
        .into_iter()
        .map(|pair| pair.result)
        .collect();
    for (message, entry) in messages() {
        if let Message::User { content } = entry {
            for (index, part) in content.iter().enumerate() {
                if matches!(part, UserContent::ToolResult(_))
                    && !answers.contains(&Part { message, index })
                {
                    return Err(io::Error::new(
                        io::ErrorKind::InvalidData,
                        format!("Message History entry {message} contains an unpaired tool result"),
                    ));
                }
            }
        }
    }
    Ok(())
}

/// Recall reads existing originals. Omit its calls and the exact answers to
/// those calls when committing the current transcript.
pub(super) fn without_tool(messages: Vec<Message>, tool: &str) -> Vec<Message> {
    let calls: HashSet<_> = messages
        .iter()
        .enumerate()
        .flat_map(|(message, entry)| {
            let parts = match entry {
                Message::Assistant(reply) => reply.content.as_slice(),
                _ => &[],
            };
            parts.iter().enumerate().filter_map(move |(index, part)| {
            matches!(part, AssistantContent::ToolCall(call) if call.function.name.as_str() == tool)
                .then_some(Part { message, index })
        })
        })
        .collect();
    if calls.is_empty() {
        return messages;
    }
    let answers: HashSet<_> = exchanges(messages.iter().enumerate())
        .into_iter()
        .filter(|pair| calls.contains(&pair.call))
        .map(|pair| pair.result)
        .collect();
    messages
        .into_iter()
        .enumerate()
        .filter_map(|(message, entry)| match entry {
            Message::Assistant(mut reply) => {
                let before = reply.content.len();
                retain_parts(&mut reply.content, message, &calls);
                (reply.content.len() == before
                    || reply.content.iter().any(|part| {
                        matches!(
                            part,
                            AssistantContent::ToolCall(_) | AssistantContent::Text(_)
                        )
                    }))
                .then_some(Message::Assistant(reply))
            }
            Message::User { mut content } => {
                retain_parts(&mut content, message, &answers);
                (!content.is_empty()).then_some(Message::User { content })
            }
            entry => Some(entry),
        })
        .collect()
}

pub(super) fn retain_parts<K: Copy + Eq + Hash, T>(
    parts: &mut Vec<T>,
    message: K,
    remove: &HashSet<Part<K>>,
) {
    let mut index = 0;
    parts.retain(|_| {
        let keep = !remove.contains(&Part { message, index });
        index += 1;
        keep
    });
}

fn blank_text(part: &UserContent) -> bool {
    matches!(part, UserContent::Text(text) if text.text.trim().is_empty())
}

#[cfg(test)]
mod tests {
    use rig::message::{AssistantMessage, CallId, ToolName};
    use serde_json::json;

    use super::*;

    #[test]
    fn removing_recall_keeps_an_independent_call_with_the_same_wire_id() {
        let recall = ToolName::new("recall").unwrap();
        let station = ToolName::new("station_reading").unwrap();
        let answer = Message::tool_result(CallId::from_wire("shared"), station.clone(), "1020 hPa");
        let reply = Message::Assistant(AssistantMessage::new(vec![AssistantContent::tool_call(
            "shared",
            station,
            json!({}),
        )]));
        let messages = vec![
            Message::Assistant(AssistantMessage::new(vec![AssistantContent::tool_call(
                "shared",
                recall.clone(),
                json!({}),
            )])),
            Message::tool_result(
                CallId::from_wire("shared"),
                recall,
                "Previously recorded facts",
            ),
            reply.clone(),
            answer.clone(),
        ];
        assert_eq!(without_tool(messages, "recall"), vec![reply, answer]);
    }
}
