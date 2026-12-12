//! The command line editor consumes keys before chart navigation.

use super::App;
use crate::{chart::FooterPresentation, cli::parse_market_target};
use crossterm::event::{KeyCode, KeyEvent, KeyEventKind, KeyModifiers};

const MAX_COMMAND_BYTES: usize = 512;

#[derive(Default)]
pub(super) struct CommandEditor {
    text: String,
    cursor: usize,
}

impl CommandEditor {
    fn apply(&mut self, key: KeyEvent) -> bool {
        match key.code {
            KeyCode::Char(character)
                if key.modifiers.is_empty() || key.modifiers == KeyModifiers::SHIFT =>
            {
                if self.text.len() + character.len_utf8() <= MAX_COMMAND_BYTES {
                    self.text.insert(self.cursor, character);
                    self.cursor += character.len_utf8();
                }
            }
            KeyCode::Left => {
                self.cursor = self.text[..self.cursor]
                    .char_indices()
                    .next_back()
                    .map_or(0, |(index, _)| index)
            }
            KeyCode::Right => {
                self.cursor = self.text[self.cursor..]
                    .char_indices()
                    .nth(1)
                    .map_or(self.text.len(), |(index, _)| self.cursor + index)
            }
            KeyCode::Home => self.cursor = 0,
            KeyCode::End => self.cursor = self.text.len(),
            KeyCode::Backspace if self.cursor != 0 => {
                let previous = self.text[..self.cursor]
                    .char_indices()
                    .next_back()
                    .map_or(0, |(index, _)| index);
                self.text.drain(previous..self.cursor);
                self.cursor = previous;
            }
            KeyCode::Delete if self.cursor != self.text.len() => {
                let next = self.text[self.cursor..]
                    .char_indices()
                    .nth(1)
                    .map_or(self.text.len(), |(index, _)| self.cursor + index);
                self.text.drain(self.cursor..next);
            }
            KeyCode::Enter => return true,
            _ => {}
        }
        false
    }
}

pub(super) fn is_force_quit(key: KeyEvent) -> bool {
    key.kind != KeyEventKind::Release
        && key.modifiers.contains(KeyModifiers::CONTROL)
        && matches!(key.code, KeyCode::Char('c' | 'C' | 'd' | 'D'))
}

pub(super) fn is_soft_quit(key: KeyEvent) -> bool {
    key.kind != KeyEventKind::Release
        && key.modifiers == KeyModifiers::NONE
        && matches!(key.code, KeyCode::Char('q') | KeyCode::Esc)
}

impl App {
    // Return true if the command line consumed the key.
    pub(super) fn handle_editor_key(&mut self, key: KeyEvent) -> bool {
        if self.editor.is_none() {
            if key.code == KeyCode::Char(':') && key.modifiers.is_empty() {
                self.editor = Some(CommandEditor::default());
                self.footer = FooterPresentation::Editing {
                    text: String::new(),
                    cursor: 0,
                };
                self.dirty = true;
                return true;
            }
            return false;
        }
        let submitted = self.editor.as_mut().is_some_and(|editor| editor.apply(key));
        if submitted {
            let text = self.editor.take().expect("editor exists").text;
            match parse_market_target(&text) {
                Ok(target) => self.begin_switch(target),
                Err(message) => {
                    self.footer = FooterPresentation::Error { message };
                    self.dirty = true;
                }
            }
        } else if let Some(editor) = &self.editor {
            self.footer = FooterPresentation::Editing {
                text: editor.text.clone(),
                cursor: editor.cursor,
            };
            self.dirty = true;
        }
        true
    }
}
