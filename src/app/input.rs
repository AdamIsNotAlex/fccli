//! Bounded terminal polling and the single, cancellation-safe input owner.

use crossterm::event::{self, Event, KeyEvent, MouseEvent};
use std::{
    collections::VecDeque,
    io,
    sync::mpsc as std_mpsc,
    thread::{self, JoinHandle as ThreadJoinHandle},
    time::Duration,
};
use tokio::sync::mpsc;

const INPUT_POLL_TIMEOUT: Duration = Duration::from_millis(10);

/// Result of one bounded terminal-input poll.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum TerminalInputPoll {
    Event(Event),
    Idle,
    Closed,
}

/// Cancellation-safe terminal input owned by the interactive input task.
///
/// Implementations must return within `timeout`, allowing the owner to be stopped and joined
/// definitively before terminal restoration.
pub trait TerminalInput: Send {
    fn poll(&mut self, timeout: Duration) -> io::Result<TerminalInputPoll>;
}

/// Production input backed by Crossterm's bounded event polling.
#[derive(Default)]
pub struct CrosstermTerminalInput;

impl CrosstermTerminalInput {
    pub const fn new() -> Self {
        Self
    }
}

impl TerminalInput for CrosstermTerminalInput {
    fn poll(&mut self, timeout: Duration) -> io::Result<TerminalInputPoll> {
        if !event::poll(timeout)? {
            return Ok(TerminalInputPoll::Idle);
        }
        event::read().map(TerminalInputPoll::Event)
    }
}

/// Deterministic input sequence for tests and injected runners.
pub struct ScriptedTerminalInput {
    events: VecDeque<(Duration, Event)>,
    close_when_empty: bool,
}

impl ScriptedTerminalInput {
    pub fn new(events: impl IntoIterator<Item = Event>) -> Self {
        Self {
            events: events
                .into_iter()
                .map(|event| (Duration::ZERO, event))
                .collect(),
            close_when_empty: true,
        }
    }

    pub fn with_delays(events: impl IntoIterator<Item = (Duration, Event)>) -> Self {
        Self {
            events: events.into_iter().collect(),
            close_when_empty: true,
        }
    }

    pub fn delayed(delay: Duration, event: Event) -> Self {
        Self {
            events: VecDeque::from([(delay, event)]),
            close_when_empty: true,
        }
    }

    pub const fn pending() -> Self {
        Self {
            events: VecDeque::new(),
            close_when_empty: false,
        }
    }
}

impl TerminalInput for ScriptedTerminalInput {
    fn poll(&mut self, timeout: Duration) -> io::Result<TerminalInputPoll> {
        let Some((remaining, _)) = self.events.front_mut() else {
            if self.close_when_empty {
                return Ok(TerminalInputPoll::Closed);
            }
            thread::sleep(timeout);
            return Ok(TerminalInputPoll::Idle);
        };
        let waited = timeout.min(*remaining);
        if !waited.is_zero() {
            thread::sleep(waited);
            *remaining -= waited;
        }
        if !remaining.is_zero() {
            return Ok(TerminalInputPoll::Idle);
        }
        let (_, event) = self.events.pop_front().expect("front event exists");
        Ok(TerminalInputPoll::Event(event))
    }
}

/// Sender half for deterministic channel-driven terminal input.
pub type ChannelTerminalInputSender = std_mpsc::Sender<Event>;

pub struct ChannelTerminalInput {
    receiver: std_mpsc::Receiver<Event>,
}

impl ChannelTerminalInput {
    pub fn channel() -> (ChannelTerminalInputSender, Self) {
        let (sender, receiver) = std_mpsc::channel();
        (sender, Self { receiver })
    }
}

impl TerminalInput for ChannelTerminalInput {
    fn poll(&mut self, timeout: Duration) -> io::Result<TerminalInputPoll> {
        match self.receiver.recv_timeout(timeout) {
            Ok(event) => Ok(TerminalInputPoll::Event(event)),
            Err(std_mpsc::RecvTimeoutError::Timeout) => Ok(TerminalInputPoll::Idle),
            Err(std_mpsc::RecvTimeoutError::Disconnected) => Ok(TerminalInputPoll::Closed),
        }
    }
}

pub(super) enum InputEvent {
    Key(KeyEvent),
    Mouse(MouseEvent),
    ResizeRequested,
    InputFailure,
}

pub(super) struct InputReaderTask {
    cancel: Option<std_mpsc::Sender<()>>,
    owner: Option<ThreadJoinHandle<()>>,
}

impl InputReaderTask {
    pub(super) fn spawn(
        mut input: Box<dyn TerminalInput>,
        sender: mpsc::UnboundedSender<InputEvent>,
    ) -> Self {
        let (cancel_tx, cancel_rx) = std_mpsc::channel();
        let owner = thread::spawn(move || {
            loop {
                match cancel_rx.try_recv() {
                    Ok(()) | Err(std_mpsc::TryRecvError::Disconnected) => break,
                    Err(std_mpsc::TryRecvError::Empty) => {}
                }
                let event = match input.poll(INPUT_POLL_TIMEOUT) {
                    Ok(TerminalInputPoll::Event(Event::Key(key))) => InputEvent::Key(key),
                    Ok(TerminalInputPoll::Event(Event::Mouse(mouse))) => InputEvent::Mouse(mouse),
                    Ok(TerminalInputPoll::Event(Event::Resize(_, _))) => {
                        InputEvent::ResizeRequested
                    }
                    Ok(TerminalInputPoll::Event(_)) | Ok(TerminalInputPoll::Idle) => continue,
                    Ok(TerminalInputPoll::Closed) => break,
                    Err(_) => {
                        let _ = sender.send(InputEvent::InputFailure);
                        break;
                    }
                };
                if sender.send(event).is_err() {
                    break;
                }
            }
        });
        Self {
            cancel: Some(cancel_tx),
            owner: Some(owner),
        }
    }

    pub(super) fn cancel_and_join(&mut self) -> bool {
        if let Some(cancel) = self.cancel.take() {
            let _ = cancel.send(());
        }
        self.owner.take().is_none_or(|owner| owner.join().is_ok())
    }
}

impl Drop for InputReaderTask {
    fn drop(&mut self) {
        let _ = self.cancel_and_join();
    }
}

#[cfg(test)]
mod input_tests {
    use super::*;
    use crossterm::event::{KeyCode, KeyModifiers};

    #[test]
    fn scripted_input_is_bounded_and_closes() {
        let key = Event::Key(KeyEvent::new(KeyCode::Char('q'), KeyModifiers::NONE));
        let mut input = ScriptedTerminalInput::new([key.clone()]);
        assert_eq!(
            input.poll(Duration::ZERO).unwrap(),
            TerminalInputPoll::Event(key)
        );
        assert_eq!(
            input.poll(Duration::ZERO).unwrap(),
            TerminalInputPoll::Closed
        );
    }

    #[test]
    fn channel_input_reports_idle_event_and_closed() {
        let (sender, mut input) = ChannelTerminalInput::channel();
        assert_eq!(input.poll(Duration::ZERO).unwrap(), TerminalInputPoll::Idle);
        let key = Event::Key(KeyEvent::new(KeyCode::Esc, KeyModifiers::NONE));
        sender.send(key.clone()).unwrap();
        assert_eq!(
            input.poll(Duration::ZERO).unwrap(),
            TerminalInputPoll::Event(key)
        );
        drop(sender);
        assert_eq!(
            input.poll(Duration::ZERO).unwrap(),
            TerminalInputPoll::Closed
        );
    }
}
