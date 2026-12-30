//! LiveArea rendering widgets.
//!
//! The LiveArea screen is composed of a transcript widget (the single
//! styled FIFO with embedded live-tool slots), a top-level reasoning band,
//! an input bar, and an info bar. Each
//! widget is behind the [`LiveAreaWidget`] trait, owns its own rendering
//! buffers, and knows how to lay itself out (via
//! [`LiveAreaWidget::min_height`] and [`LiveAreaWidget::flexible`]) and paint
//! itself (via [`LiveAreaWidget::render`]).
//!
//! [`screen_app::compose`](crate::tui::screen_app::compose) iterates the
//! widgets top-to-bottom, splits the screen by their minimum heights and
//! flexibility, and collects any overflow lines returned by the transcript
//! widget. Widgets
//! never commit scrollback themselves — that remains the caller's
//! responsibility.

pub use crate::tui::render_context::{HistorySearchRender, RenderContext};
use ratatui::{buffer::Buffer, layout::Rect, text::Line};

mod command_tooltip;
mod info_bar;
mod input_bar;
mod layout;
mod lines;
mod queued;
mod streaming;
mod transcript;

pub(crate) use command_tooltip::render_command_tooltip;
pub use info_bar::InfoBarWidget;
pub use input_bar::InputBarWidget;
pub(crate) use layout::layout_widgets;
pub(crate) use lines::{completed_tool_line, render_wrapped_tail, wrapped_line_rows};
pub(super) use queued::QueuedWidget;
pub use streaming::StreamingWidget;
pub use transcript::{TranscriptWidget, TurnEnding};

#[cfg(test)]
mod test_support;

/// A single LiveArea rendering region.
///
/// Widgets may be nested. A container's
/// [`min_height`](Self::min_height), [`desired_height`](Self::desired_height),
/// and [`max_height`](Self::max_height) are the sums of its children's
/// answers; width travels down as the already-reduced inner width, while
/// height travels up. Layout is driven by a shared recursive engine over a
/// slice of `&mut dyn LiveAreaWidget`.
pub trait LiveAreaWidget {
    /// The fewest rows this widget can tolerate at the given width and render
    /// context. This is the floor the priority system shrinks down to.
    fn min_height(&self, width: u16, ctx: &RenderContext) -> u16;

    /// Whether this widget may absorb leftover rows in the expand pass.
    /// Defaults to `false`.
    fn flexible(&self, _ctx: &RenderContext) -> bool {
        false
    }

    /// Bring this widget's buffer into its final state for the frame. This
    /// is the single place content is mutated before measurement: the
    /// transcript rebuilds a dirty response region into its FIFO and
    /// finalizes its embedded streaming children. Defaults to a no-op.
    fn finalize(&mut self, _width: u16) {}

    /// Render this widget into `area`. This is paint-only: overflow is
    /// reported separately via [`take_overflow`](Self::take_overflow).
    fn render(&mut self, area: Rect, buf: &mut Buffer, ctx: &RenderContext);

    /// Drain and return any lines that do not fit in `available_rows` at
    /// the given width. The widget decides what happens to its head.
    fn take_overflow(
        &mut self,
        _available_rows: u16,
        _width: u16,
        _ctx: &RenderContext,
    ) -> Vec<Line<'static>> {
        Vec::new()
    }

    /// Short, stable label for telemetry. Concrete widgets that benefit
    /// from a stable name override this; the fallback is the full type
    /// path, which is unique but verbose.
    #[cfg(feature = "telemetry")]
    fn name(&self) -> &'static str {
        std::any::type_name::<Self>()
    }

    /// Layout priority when the viewport is too short for every widget's
    /// requested height. **Lower value is downsized first.** The input bar
    /// returns the highest value so it is the last widget to lose rows.
    fn size_priority(&self) -> i32 {
        0
    }

    /// The height this widget *wants* at the given width, given the current
    /// render context. Flexible widgets distinguish "how much I want" from
    /// "how little I can tolerate" (their minimum height): the desired
    /// height is what they report when space is plentiful, while the
    /// minimum is what they shrink down to when space is contested. Defaults
    /// to the widget's minimum height.
    fn desired_height(&self, width: u16, ctx: &RenderContext) -> u16 {
        self.min_height(width, ctx)
    }

    /// Ordering for committing overflow to scrollback. **Lower value is
    /// committed first.** Only the transcript produces overflow today, but
    /// the integer gives the shared engine a deterministic ordering if more
    /// than one widget ever does.
    fn overflow_priority(&self) -> i32 {
        0
    }

    /// The maximum height this widget may be allocated, as a first-class
    /// layout constraint. Defaults to `u16::MAX` (uncapped). The input bar
    /// caps at 5 rows, and a streaming widget caps at its title rows plus
    /// the stream row cap.
    fn max_height(&self, _width: u16, _ctx: &RenderContext) -> u16 {
        u16::MAX
    }
}
