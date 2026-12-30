use super::call_row::CommittedTitle;
use crate::tui::buffer::LineBuffer;
use ratatui::text::Line;

fn lift_tail(lines: &mut LineBuffer, start: usize) -> Vec<Line<'static>> {
    (start..lines.len())
        .rev()
        .map(|index| lines.remove(index))
        .collect()
}

pub(super) struct Fifo {
    lines: LineBuffer,
    titles: Vec<(usize, CommittedTitle)>,
    width: Option<u16>,
}

impl Fifo {
    pub fn new() -> Self {
        Self {
            lines: LineBuffer::new(),
            titles: Vec::new(),
            width: None,
        }
    }

    pub fn visible_lines(&self) -> &[Line<'static>] {
        self.lines.visible_lines()
    }
    pub fn len(&self) -> usize {
        self.lines.len()
    }
    pub fn is_title(&self, index: usize) -> bool {
        self.titles.iter().any(|(slot, _)| *slot == index)
    }
    pub fn push(&mut self, line: Line<'static>) {
        self.lines.push(line);
    }
    pub fn insert(&mut self, index: usize, line: Line<'static>) {
        for (slot, _) in &mut self.titles {
            if *slot >= index {
                *slot += 1;
            }
        }
        self.lines.insert(index, line);
    }
    pub fn insert_title(&mut self, index: usize, title: CommittedTitle, width: u16) {
        self.reproject(width);
        self.insert(index, title.line(width));
        self.titles.push((index, title));
    }
    pub fn remove(&mut self, index: usize) -> Line<'static> {
        self.titles.retain(|(slot, _)| *slot != index);
        for (slot, _) in &mut self.titles {
            if *slot > index {
                *slot -= 1;
            }
        }
        self.lines.remove(index)
    }
    pub fn drain_head(&mut self, count: usize) {
        self.titles.retain(|(slot, _)| *slot >= count);
        for (slot, _) in &mut self.titles {
            *slot -= count;
        }
        self.lines.drain_head(count);
    }
    pub fn move_head_into(&mut self, count: usize, destination: &mut Self, index: usize) {
        let mut moved_titles = Vec::new();
        let mut retained_titles = Vec::new();
        for (slot, title) in self.titles.drain(..) {
            if slot < count {
                moved_titles.push((index + slot, title));
            } else {
                retained_titles.push((slot - count, title));
            }
        }
        self.titles = retained_titles;
        for (slot, _) in &mut destination.titles {
            if *slot >= index {
                *slot += count;
            }
        }
        let source_tail = lift_tail(&mut self.lines, count);
        let destination_tail = lift_tail(&mut destination.lines, index);
        for line in lift_tail(&mut self.lines, 0).into_iter().rev() {
            destination.lines.push(line);
        }
        for line in source_tail.into_iter().rev() {
            self.lines.push(line);
        }
        for line in destination_tail.into_iter().rev() {
            destination.lines.push(line);
        }
        destination.titles.extend(moved_titles);
        destination.width = None;
    }

    pub fn truncate(&mut self, len: usize) {
        self.titles.retain(|(slot, _)| *slot < len);
        self.lines.truncate(len);
    }
    pub fn clear(&mut self) {
        self.lines.clear();
        self.titles.clear();
    }
    pub fn reproject(&mut self, width: u16) -> bool {
        if self.width == Some(width) {
            return false;
        }
        for (slot, title) in &self.titles {
            self.lines.remove(*slot);
            self.lines.insert(*slot, title.line(width));
        }
        self.width = Some(width);
        true
    }
}
