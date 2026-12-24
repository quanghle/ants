//! Keys understood by the chat, independent of a terminal or host.

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Key {
    Up,
    Down,
    PageUp,
    PageDown,
    Home,
    End,
    Tab,
    Enter,
    Esc,
    Backspace,
    Delete,
    Left,
    Right,
    /// Ctrl-J, Shift-Enter or Alt-Enter: a new line in the command bar.
    Newline,
    /// Ctrl-C.
    Interrupt,
    /// Ctrl and another key: Ctrl-F, Ctrl-L, Ctrl-X and the like.
    Ctrl(char),
    /// Alt and a character: Alt-B, Alt-F and Alt-D in the command bar.
    Alt(char),
    /// Alt-Backspace: delete the word before the cursor in the command bar.
    AltBackspace,
    /// Ctrl-Left or Alt-Left: a word back in the command bar.
    WordLeft,
    /// Ctrl-Right or Alt-Right: a word on in the command bar.
    WordRight,
    /// Ctrl-Home: the thread's first message, the bar focused too.
    CtrlHome,
    /// Ctrl-End: the thread's latest message, the bar focused too.
    CtrlEnd,
    Char(char),
}
