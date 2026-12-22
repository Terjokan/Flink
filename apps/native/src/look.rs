//! Colours and the small parts every screen is made of. The values are those of
//! `ui/css/app.css`, so both versions of Flink look the same.
use gpui_kit::component::input::{Input, InputState};
use gpui_kit::component::theme::{Theme, ThemeMode};
use gpui_kit::prelude::*;
use gpui_kit::*;

use crate::words::{icon_svg, t};

#[derive(Clone, Copy)]
pub struct Look {
    pub rail: Hsla,
    pub side: Hsla,
    pub bg: Hsla,
    pub raised: Hsla,
    pub field: Hsla,
    pub hover: Hsla,
    pub active: Hsla,
    pub line: Hsla,
    pub fg: Hsla,
    pub muted: Hsla,
    pub accent: Hsla,
    pub accent_strong: Hsla,
    pub accent_text: Hsla,
    pub good: Hsla,
    pub bad: Hsla,
    pub bad_fill: Hsla,
}

impl Look {
    pub fn new(dark: bool) -> Self {
        let c = |d: u32, l: u32| -> Hsla { rgb(if dark { d } else { l }).into() };
        Self {
            rail: c(0x14_151a, 0xdc_dfe8),
            side: c(0x1c_1d24, 0xec_eef3),
            bg: c(0x24_262f, 0xff_ffff),
            raised: c(0x2c_2f3a, 0xf4_f5f9),
            field: c(0x18_1920, 0xe9_ebf1),
            hover: c(0x32_3543, 0xdf_e2eb),
            active: c(0x3b_3f50, 0xd1_d5e3),
            line: c(0x37_3a48, 0xd6_d9e3),
            fg: c(0xec_eef4, 0x1d_1f28),
            muted: c(0xa5_a9ba, 0x59_5e70),
            accent: c(0x6c_7bff, 0x51_60e6),
            accent_strong: c(0x55_63ec, 0x41_4fd0),
            accent_text: c(0xa9_b3ff, 0x3f_4cc6),
            good: c(0x46_c98b, 0x14_804f),
            bad: c(0xff_8087, 0xb8_232f),
            bad_fill: c(0xc9_3a45, 0xc2_2f3b),
        }
    }

    /// The text fields come from a component library with its own theme: give it our colours.
    pub fn apply(self, dark: bool, window: &mut Window, cx: &mut App) {
        let mode = if dark { ThemeMode::Dark } else { ThemeMode::Light };
        Theme::change(mode, Some(window), cx);
        let theme = Theme::global_mut(cx);
        theme.colors.background = self.field;
        theme.colors.foreground = self.fg;
        theme.colors.muted_foreground = self.muted;
        theme.colors.border = self.line;
        theme.colors.input = self.line;
        theme.colors.caret = self.fg;
        theme.colors.ring = self.accent_text;
        theme.colors.primary = self.accent_strong;
        theme.colors.selection = self.accent.opacity(0.4);
        theme.colors.popover = self.raised;
        theme.colors.popover_foreground = self.fg;
        theme.colors.scrollbar_thumb = self.active;
    }
}

pub fn row() -> Div {
    div().flex().flex_row().items_center()
}

pub fn column() -> Div {
    div().flex().flex_col()
}

pub fn icon(name: &str, color: Hsla) -> Svg {
    svg().data(icon_svg(name)).size_5().flex_none().text_color(color)
}

#[derive(Clone, Copy, PartialEq)]
pub enum Kind {
    Primary,
    Secondary,
    Danger,
    Ghost,
}

pub fn button(
    l: Look,
    id: impl Into<ElementId>,
    label: impl Into<SharedString>,
    kind: Kind,
) -> Stateful<Div> {
    icon_label(l, id, None, label, kind)
}

pub fn icon_label(
    l: Look,
    id: impl Into<ElementId>,
    icon_name: Option<&str>,
    label: impl Into<SharedString>,
    kind: Kind,
) -> Stateful<Div> {
    let label = label.into();
    let (bg, over, fg) = match kind {
        Kind::Primary => (l.accent_strong, l.accent, white()),
        Kind::Secondary => (l.hover, l.active, l.fg),
        Kind::Danger => (l.bad_fill, l.bad_fill.opacity(0.85), white()),
        Kind::Ghost => (transparent_black(), l.hover, l.muted),
    };
    row()
        .id(id)
        .role(Role::Button)
        .aria_label(label.clone())
        .tab_index(0)
        .focus_visible(|s| s.border_color(l.accent_text))
        .border_2()
        .border_color(transparent_black())
        .flex_none()
        .justify_center()
        .gap_2()
        .px_4()
        .py_1p5()
        .rounded_lg()
        .cursor_pointer()
        .bg(bg)
        .hover(|s| s.bg(over))
        .text_color(fg)
        .font_weight(FontWeight::SEMIBOLD)
        .children(icon_name.map(|n| icon(n, fg)))
        .child(label)
}

pub fn icon_button(
    l: Look,
    id: impl Into<ElementId>,
    name: &str,
    label: impl Into<SharedString>,
) -> Stateful<Div> {
    let label = label.into();
    row()
        .id(id)
        .role(Role::Button)
        .aria_label(label.clone())
        .tab_index(0)
        .focus_visible(|s| s.border_color(l.accent_text))
        .border_2()
        .border_color(transparent_black())
        .flex_none()
        .justify_center()
        .size_9()
        .rounded_lg()
        .cursor_pointer()
        .hover(|s| s.bg(l.hover))
        .tooltip(move |_, cx| {
            let label = label.clone();
            cx.new(|_| Tip { l, label }).into()
        })
        .child(icon(name, l.muted))
}

pub struct Tip {
    pub l: Look,
    pub label: SharedString,
}

impl Render for Tip {
    fn render(&mut self, _: &mut Window, _: &mut Context<Self>) -> impl IntoElement {
        div()
            .px_2()
            .py_1()
            .rounded_md()
            .bg(self.l.rail)
            .border_1()
            .border_color(self.l.line)
            .text_color(self.l.fg)
            .text_sm()
            .child(self.label.clone())
    }
}

const PICTURE_COLOURS: [u32; 8] = [
    0x4e_63d9, 0xb0_457f, 0x23_806b, 0xa8_562a, 0x7a_50c7, 0x2b_7aa8, 0xb3_404a, 0x5f_7a2a,
];

/// A round picture made from the name: initials on one of eight colours chosen by the id.
pub fn avatar(name: &str, id: &str, size: f32) -> Div {
    let words: Vec<&str> = name
        .split_whitespace()
        .filter(|w| w.starts_with(|c: char| c.is_alphanumeric() || !c.is_ascii()))
        .collect();
    let first = |w: Option<&&str>| w.and_then(|w| w.chars().next());
    let second = (words.len() > 1).then(|| first(words.last())).flatten();
    let letters: String = [Some(first(words.first()).unwrap_or('?')), second]
        .into_iter()
        .flatten()
        .flat_map(char::to_uppercase)
        .collect();
    let number = id
        .get(..6)
        .and_then(|s| usize::from_str_radix(s, 16).ok())
        .unwrap_or(0);
    row()
        .flex_none()
        .justify_center()
        .size(rems(size))
        .rounded_full()
        .bg(rgb(PICTURE_COLOURS[number % PICTURE_COLOURS.len()]))
        .text_color(white())
        .text_size(rems(size * 0.37))
        .font_weight(FontWeight::BOLD)
        .child(letters)
}

pub fn badge(l: Look, count: u32) -> Option<Div> {
    (count > 0).then(|| {
        row()
            .flex_none()
            .justify_center()
            .min_w_5()
            .h_5()
            .px_1()
            .rounded_full()
            .bg(l.bad_fill)
            .text_color(white())
            .text_xs()
            .font_weight(FontWeight::BOLD)
            .child(if count > 99 {
                "99+".to_owned()
            } else {
                count.to_string()
            })
    })
}

pub fn hint(l: Look, text: impl Into<SharedString>) -> Div {
    div().text_sm().text_color(l.muted).child(text.into())
}

pub fn problem(l: Look, text: impl Into<SharedString>) -> Div {
    div().text_sm().text_color(l.bad).child(text.into())
}

pub fn strong(text: impl Into<SharedString>) -> Div {
    div().font_weight(FontWeight::SEMIBOLD).child(text.into())
}

pub fn title(text: impl Into<SharedString>) -> Div {
    div().text_2xl().font_weight(FontWeight::BOLD).child(text.into())
}

pub fn card(l: Look) -> Div {
    column().items_start().gap_3().p_4().rounded_xl().bg(l.raised)
}

pub fn card_title(l: Look, icon_name: &str, key: &str) -> Div {
    row()
        .w_full()
        .gap_2()
        .child(icon(icon_name, l.fg))
        .child(strong(t(key)).flex_1().min_w_0())
}

pub fn address(l: Look, text: impl Into<SharedString>) -> Div {
    div()
        .min_w_0()
        .text_xs()
        .text_color(l.muted)
        .font_family(if cfg!(windows) { "Consolas" } else { "monospace" })
        .child(text.into())
}

pub fn field(l: Look, label: String, state: &Entity<InputState>, note: Option<String>) -> Div {
    column()
        .w_full()
        .gap_1()
        .child(strong(label.clone()).text_sm())
        .child(Input::new(state).bg(l.field).aria_label(label))
        .children(note.map(|n| hint(l, n)))
}

/// The dot in front of "Connected".
pub fn state_dot(l: Look, on: bool) -> Div {
    div()
        .flex_none()
        .size_2p5()
        .rounded_full()
        .border_2()
        .border_color(if on { l.good } else { l.muted })
        .when(on, |d| d.bg(l.good))
}

pub fn switch(l: Look, id: impl Into<ElementId>, on: bool, label: String) -> Stateful<Div> {
    row()
        .id(id)
        .role(Role::Switch)
        .aria_label(label)
        .tab_index(0)
        .focus_visible(|s| s.border_color(l.accent_text))
        .border_2()
        .border_color(transparent_black())
        .flex_none()
        .cursor_pointer()
        .w_12()
        .h_7()
        .p_0p5()
        .rounded_full()
        .bg(if on { l.accent_strong } else { l.active })
        .when(on, Styled::justify_end)
        .child(div().size_5().rounded_full().bg(white()))
}
