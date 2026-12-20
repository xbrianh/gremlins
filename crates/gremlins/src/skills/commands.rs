/// A literal skill fragment or a command to execute before assembly.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) enum SkillPiece {
    Text(String),
    Command(String),
}

pub(super) fn split_commands(body: &str) -> Vec<SkillPiece> {
    let mut pieces = Vec::new();
    let mut cursor = 0;
    let mut text_start = 0;
    while cursor < body.len() {
        let rest = &body[cursor..];
        let line_start = cursor == 0 || body.as_bytes()[cursor - 1] == b'\n';
        let block = line_start
            .then(|| block_command(rest))
            .flatten()
            .map(|(length, command)| (length, command.replace("\r\n", "\n")));
        if line_start
            && rest.lines().next() == Some("```!")
            && !rest.lines().skip(1).any(|line| line == "```")
        {
            break;
        }
        let boundary = line_start || matches!(body.as_bytes()[cursor - 1], b' ' | b'\t');
        let command = block.or_else(|| {
            boundary
                .then(|| inline_command(rest))
                .flatten()
                .map(|(length, command)| (length, command.to_owned()))
        });
        if let Some((length, command)) = command {
            if text_start < cursor {
                pieces.push(SkillPiece::Text(body[text_start..cursor].into()));
            }
            pieces.push(SkillPiece::Command(command));
            cursor += length;
            text_start = cursor;
        } else {
            cursor += rest.chars().next().unwrap().len_utf8();
        }
    }
    if text_start < body.len() {
        pieces.push(SkillPiece::Text(body[text_start..].into()));
    }
    pieces
}

fn inline_command(text: &str) -> Option<(usize, &str)> {
    let tail = text.strip_prefix("!`")?;
    let end = tail.find(['`', '\n', '\r'])?;
    if tail.as_bytes()[end] != b'`' || tail[..end].trim().is_empty() {
        return None;
    }
    Some((end + 3, &tail[..end]))
}

fn block_command(text: &str) -> Option<(usize, &str)> {
    let opening = text.find('\n')?;
    if text[..opening].trim_end_matches('\r') != "```!" {
        return None;
    }
    let start = opening + 1;
    let mut cursor = start;
    for line in text[start..].split_inclusive('\n') {
        let content = line.trim_end_matches('\n').trim_end_matches('\r');
        if content == "```" {
            let command = &text[start..cursor];
            return (!command.trim().is_empty())
                .then_some((cursor + line.trim_end_matches('\n').len(), command));
        }
        cursor += line.len();
    }
    None
}

/// Classify exit 1 using only the final nonblank line's last command.
pub(crate) fn command_allows_exit_one(command: &str) -> bool {
    let Some(line) = command.lines().rev().find(|line| !line.trim().is_empty()) else {
        return false;
    };
    if shlex::split(line).is_none() {
        return false;
    }
    let Some(words) = shlex::split(last_command(line)) else {
        return false;
    };
    match words.first().map(String::as_str) {
        Some("grep" | "egrep" | "fgrep" | "rg" | "find" | "diff" | "cmp" | "test" | "[") => true,
        Some("git") => matches!(words.get(1).map(String::as_str), Some("diff" | "grep")),
        _ => false,
    }
}

fn last_command(line: &str) -> &str {
    let mut chars = line.char_indices().peekable();
    let mut quote = None;
    let mut start = 0;
    let mut in_word = false;
    while let Some((index, ch)) = chars.next() {
        if ch == '\\' && quote != Some('\'') {
            in_word = true;
            chars.next();
            continue;
        }
        if let Some(delimiter) = quote {
            if ch == delimiter {
                quote = None;
            }
            continue;
        }
        match ch {
            '#' if !in_word => break,
            '\'' | '"' => {
                quote = Some(ch);
                in_word = true;
            }
            ';' => {
                while chars
                    .peek()
                    .is_some_and(|(_, next)| matches!(next, ' ' | '\t'))
                {
                    chars.next();
                }
                if chars.peek().is_none_or(|(_, next)| *next == '#') {
                    return &line[start..index];
                }
                start = index + 1;
                in_word = false;
            }
            '|' => {
                start = index + 1;
                in_word = false;
            }
            '&' if chars.peek().is_some_and(|(_, next)| *next == '&') => {
                start = chars.next().unwrap().0 + 1;
                in_word = false;
            }
            '&' if !line[..index].ends_with(['>', '<'])
                && !chars.peek().is_some_and(|(_, next)| *next == '>') =>
            {
                start = index + 1;
                in_word = false;
            }
            ' ' | '\t' | '<' | '>' | '(' | ')' | '&' => in_word = false,
            _ => in_word = true,
        }
    }
    &line[start..]
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn exit_one_table() {
        for (command, allowed) in [
            ("grep needle file", true),
            ("git grep x", true),
            ("git status", false),
            ("git -C . diff", false),
            ("echo x|grep y", true),
            ("echo x || rg y", true),
            ("echo x&&test -f a", true),
            ("echo x & grep y", true),
            ("grep y >&2", true),
            ("echo x;diff a b", true),
            ("grep x | cat", false),
            ("false # | grep", false),
            ("grep x file # | cat", true),
            ("echo item#tag | grep x", true),
            ("grep x || echo no", false),
            ("echo 'a | grep'", false),
            ("echo \"|\" grep", false),
            (r"echo \| grep", false),
            ("grep '|' file", true),
            ("echo x\nrg y\n \n", true),
            ("rg x\necho y", false),
            ("grep 'unterminated", false),
            ("echo x |", false),
            ("test -f missing;", true),
            ("test -f missing; # optional", true),
            ("", false),
            (" \n", false),
        ] {
            assert_eq!(command_allows_exit_one(command), allowed, "{command:?}");
        }
    }
}
