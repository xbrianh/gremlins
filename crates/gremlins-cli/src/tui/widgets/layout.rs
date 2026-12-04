use super::{LiveAreaWidget, RenderContext};
use ratatui::text::Line;

/// Result of a recursive layout pass: allocated heights (in child order) and
/// priority-ordered overflow lines.
pub(crate) struct WidgetLayout {
    pub(crate) heights: Vec<u16>,
    pub(crate) overflow: Vec<(i32, Line<'static>)>,
}

/// The shared recursive layout engine.
///
/// This performs the measurement/allocate/drain portion of the frame over an
/// ordered slice of `&mut dyn LiveAreaWidget`:
///
/// 1. finalize every child at `width`,
/// 2. measure min/desired/max from finalized content,
/// 3. allocate viewport rows with priority-aware shrink/expand,
/// 4. drain each child's overflow, ordered by `overflow_priority`.
///
/// Painting is deliberately left to the caller only because containers such
/// as [`TranscriptWidget`](super::TranscriptWidget) paint their children between bands that are not
/// themselves widgets. The returned `overflow` is sorted low-priority first.
pub(crate) fn layout_widgets(
    widgets: &mut [&mut dyn LiveAreaWidget],
    width: u16,
    viewport_rows: u16,
    ctx: &RenderContext,
) -> WidgetLayout {
    for w in widgets.iter_mut() {
        w.finalize(width);
    }

    let n = widgets.len();
    let mut min_heights = vec![0u16; n];
    let mut desired_heights = vec![0u16; n];
    let mut max_heights = vec![0u16; n];

    for (i, w) in widgets.iter().enumerate() {
        let h = w.min_height(width, ctx);
        let max = w.max_height(width, ctx);
        // Force the minimum into [0, max] so a widget whose minimum exceeds
        // its cap cannot drive below-minimum shrinking.
        min_heights[i] = h.min(max);
        max_heights[i] = max;
        // Clamp desired height to [min, max] so allocation honors both
        // bounds uniformly.
        desired_heights[i] = w.desired_height(width, ctx).max(h).min(max);
    }

    // Shrink pass: when the sum of desired heights exceeds the viewport,
    // shrink in ascending size_priority order (lowest first) from desired
    // down to minimum, then below minimum if still over budget. The total is
    // tracked in `u32` so uncapped desired heights cannot overflow a `u16`
    // sum before being clamped to the viewport.
    let mut heights = desired_heights.clone();
    let mut total: u32 = heights.iter().map(|&h| h as u32).sum();
    let rows = viewport_rows as u32;
    if total > rows {
        let mut order: Vec<usize> = (0..n).collect();
        order.sort_by_key(|&i| widgets[i].size_priority());
        for &i in &order {
            if total <= rows {
                break;
            }
            let excess = total - rows;
            let shrinkable = heights[i].saturating_sub(min_heights[i]) as u32;
            let shrink = shrinkable.min(excess);
            heights[i] -= shrink as u16;
            total -= shrink;
        }
        for &i in &order {
            if total <= rows {
                break;
            }
            let excess = total - rows;
            let shrink = (heights[i] as u32).min(excess);
            heights[i] -= shrink as u16;
            total -= shrink;
        }
    }

    // Expand pass: give remaining rows to the highest-priority flexible
    // widget.
    if total < rows {
        let remaining = (rows - total) as u16;
        let mut best: Option<usize> = None;
        let mut best_prio = i32::MIN;
        for (i, widget) in widgets.iter().enumerate() {
            if widget.flexible(ctx) && widget.size_priority() > best_prio {
                best_prio = widget.size_priority();
                best = Some(i);
            }
        }
        if let Some(i) = best {
            heights[i] += remaining;
        }
    }

    // Cap every allocated height at its widget's max so the expand pass
    // cannot exceed a first-class cap (e.g. the input bar's 5-row limit or a
    // streaming widget's row cap).
    for (i, height) in heights.iter_mut().enumerate() {
        *height = (*height).min(max_heights[i]);
    }

    #[cfg(feature = "telemetry")]
    {
        let segments: Vec<String> = widgets
            .iter()
            .enumerate()
            .map(|(i, w)| {
                format!(
                    "{} min={} desired={} max={} allocated={} flexible={} priority={}",
                    w.name(),
                    min_heights[i],
                    desired_heights[i],
                    max_heights[i],
                    heights[i],
                    w.flexible(ctx),
                    w.size_priority()
                )
            })
            .collect();
        log::info!("WIDGET_LAYOUT {}", segments.join("; "));
    }

    let mut overflow: Vec<(i32, Line<'static>)> = Vec::new();
    for (i, w) in widgets.iter_mut().enumerate() {
        let h = heights[i];
        let prio = w.overflow_priority();
        for line in w.take_overflow(h, width, ctx) {
            overflow.push((prio, line));
        }
    }
    overflow.sort_by_key(|(prio, _)| *prio);

    WidgetLayout { heights, overflow }
}
