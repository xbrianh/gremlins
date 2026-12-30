use serde::{Deserialize, Serialize};

/// The end of a tool's display that should remain visible when space is limited.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum DisplayEnd {
    Start,
    End,
}

/// Human-facing tool output, independent of the model's result text.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ToolDisplay {
    pub text: String,
    pub keep: DisplayEnd,
    pub note: Option<String>,
}

impl ToolDisplay {
    pub(crate) const MAX_BYTES: usize = 4 * 1024;

    pub fn new(text: impl AsRef<str>, keep: DisplayEnd, note: Option<String>) -> Self {
        let text = text.as_ref();
        let text = if text.len() > Self::MAX_BYTES {
            match keep {
                DisplayEnd::Start => {
                    let mut end = Self::MAX_BYTES;
                    while !text.is_char_boundary(end) {
                        end -= 1;
                    }
                    &text[..end]
                }
                DisplayEnd::End => {
                    let mut start = text.len() - Self::MAX_BYTES;
                    while !text.is_char_boundary(start) {
                        start += 1;
                    }
                    &text[start..]
                }
            }
        } else {
            text
        };
        Self {
            text: text.to_owned(),
            keep,
            note,
        }
    }

    pub fn summary(&self) -> &str {
        if let Some(note) = &self.note {
            return note.lines().next().unwrap_or("");
        }
        let mut lines = self.text.lines().filter(|line| !line.trim().is_empty());
        match self.keep {
            DisplayEnd::Start => lines.next(),
            DisplayEnd::End => lines.next_back(),
        }
        .unwrap_or("")
    }
}

impl From<&str> for ToolDisplay {
    fn from(text: &str) -> Self {
        Self::new(text, DisplayEnd::Start, None)
    }
}

impl From<String> for ToolDisplay {
    fn from(text: String) -> Self {
        Self::from(text.as_str())
    }
}
