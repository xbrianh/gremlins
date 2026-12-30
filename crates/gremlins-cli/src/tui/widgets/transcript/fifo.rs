use super::call_row::CommittedTitle;
use crate::tui::buffer::LineBuffer;
use ratatui::text::Line;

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
    pub fn is_empty(&self) -> bool {
        self.lines.is_empty()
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
