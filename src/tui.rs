use std::{
    collections::BTreeMap,
    io::{self, IsTerminal, Stdout, Write},
    path::{Path, PathBuf},
    sync::{Arc, mpsc},
    time::{Duration, Instant},
};

use anyhow::{Result, ensure};
use base64::{Engine, engine::general_purpose::STANDARD};
use crossterm::{
    event::{self, Event, KeyCode, KeyEvent, KeyEventKind, KeyModifiers},
    execute,
    terminal::{EnterAlternateScreen, LeaveAlternateScreen, disable_raw_mode, enable_raw_mode},
};
use matrix_sdk::ruma::{OwnedEventId, OwnedRoomId};
use ratatui::{
    Frame, Terminal,
    backend::CrosstermBackend,
    layout::{Constraint, Layout},
    style::{Color, Modifier, Style},
    widgets::{Block, Borders, List, ListItem, ListState, Paragraph, Wrap},
};
use unicode_segmentation::UnicodeSegmentation;

use crate::search::{Message, PAGE_SIZE, Page, Reader, Revision, Room, sanitize};

const POLL: Duration = Duration::from_millis(80);
const REFRESH: Duration = Duration::from_millis(600);
const SELECTED: Style = Style::new().fg(Color::Black).bg(Color::Cyan);

#[derive(Clone)]
enum View {
    Rooms {
        filter: String,
    },
    Timeline(OwnedRoomId),
    Search {
        text: String,
        room: Option<OwnedRoomId>,
        sender: Option<String>,
    },
    Thread {
        room: OwnedRoomId,
        root: OwnedEventId,
    },
}

impl View {
    fn room(&self) -> Option<&OwnedRoomId> {
        match self {
            Self::Timeline(room) | Self::Thread { room, .. } => Some(room),
            Self::Search { room, .. } => room.as_ref(),
            Self::Rooms { .. } => None,
        }
    }
}

#[derive(Clone, Default)]
enum Navigation {
    #[default]
    Start,
    Anchor(OwnedEventId),
    Before(Box<Message>),
    After(Box<Message>),
    Ranked(u32),
}

struct Request {
    id: u64,
    view: View,
    navigation: Navigation,
    selected: Option<Selection>,
    visible: Option<Revision>,
    poll: bool,
}

#[derive(Clone, PartialEq, Eq)]
struct Selection {
    room: OwnedRoomId,
    event: Option<OwnedEventId>,
}
type RootPreviews = BTreeMap<(OwnedRoomId, OwnedEventId), Option<Message>>;

impl Request {
    fn offset(&self) -> u32 {
        match self.navigation {
            Navigation::Ranked(offset) => offset,
            _ => 0,
        }
    }
}

#[derive(Default)]
struct Content {
    messages: Vec<Message>,
    room_rows: Vec<usize>,
    rooms: Arc<Vec<Room>>,
    roots: RootPreviews,
    previous: bool,
    next: bool,
    selected: usize,
    offset: u32,
    revision: Option<Revision>,
}

impl Content {
    fn room(&self, id: &OwnedRoomId) -> Option<&Room> {
        self.rooms.iter().find(|room| room.info.id == *id)
    }
}

struct Worker {
    root: PathBuf,
    account: Option<String>,
    reader: Option<Reader>,
    rooms: Arc<Vec<Room>>,
}

enum Reply {
    Changed(Box<Content>),
    Unchanged,
    Error(String),
}

impl Worker {
    fn run(mut self, requests: mpsc::Receiver<Request>, replies: mpsc::Sender<(u64, Reply)>) {
        while let Ok(request) = requests.recv() {
            let request = requests.try_iter().last().unwrap_or(request);
            let reply = self.request(&request);
            if replies.send((request.id, reply)).is_err() {
                return;
            }
        }
    }

    fn request(&mut self, request: &Request) -> Reply {
        for _ in 0..3 {
            let reader = match Reader::open(&self.root, self.account.as_deref()) {
                Ok(reader) => reader,
                Err(error) => {
                    self.reader = None;
                    return Reply::Error(format!("{error:#}"));
                }
            };
            let revision = reader.revision;
            if self
                .reader
                .as_ref()
                .is_none_or(|reader| reader.revision != revision)
            {
                match reader.rooms() {
                    Ok(rooms) => self.rooms = Arc::new(rooms),
                    Err(error) if Reader::is_modified(&error) => continue,
                    Err(error) => {
                        return Reply::Error(format!("{error:#}"));
                    }
                }
                self.reader = Some(reader);
            }
            if request.poll && request.visible == Some(revision) {
                return Reply::Unchanged;
            }
            let reader = self.reader.as_ref().unwrap();
            let result = load(reader, self.rooms.clone(), request);
            if result.as_ref().is_err_and(Reader::is_modified) {
                self.reader = None;
                continue;
            }
            match Reader::open(&self.root, self.account.as_deref()) {
                Ok(current) if current.revision != revision => continue,
                Err(error) => {
                    self.reader = None;
                    return Reply::Error(format!("{error:#}"));
                }
                _ => {}
            }
            return match result {
                Ok(content) => Reply::Changed(Box::new(content)),
                Err(error) => Reply::Error(format!("{error:#}")),
            };
        }
        Reply::Error("Index is changing. Refreshing shortly.".into())
    }
}

fn load(reader: &Reader, rooms: Arc<Vec<Room>>, request: &Request) -> Result<Content> {
    let mut content = Content {
        rooms,
        revision: Some(reader.revision),
        ..Content::default()
    };
    match &request.view {
        View::Rooms { filter } => {
            let filter = filter.to_lowercase();
            content.room_rows = content
                .rooms
                .iter()
                .enumerate()
                .filter_map(|(index, room)| {
                    (room.label().to_lowercase().contains(&filter)
                        || room.info.id.as_str().to_lowercase().contains(&filter))
                    .then_some(index)
                })
                .collect();
        }
        View::Search { text, room, sender } => {
            let offset = if request.visible == Some(reader.revision) {
                request.offset()
            } else {
                0
            };
            (content.messages, content.next) =
                reader.search(text, room.as_deref(), sender.as_deref(), offset)?;
            content.previous = offset != 0;
            content.offset = offset;
        }
        View::Timeline(room) => load_timeline(reader, request, &mut content, room, None)?,
        View::Thread { room, root } => {
            load_timeline(reader, request, &mut content, room, Some(root))?
        }
    }
    if let Some(Selection {
        room,
        event: Some(event),
    }) = &request.selected
        && let Some(index) = content
            .messages
            .iter()
            .position(|row| row.room_id == *room && row.event_id == *event)
    {
        content.selected = index;
    }
    if matches!(request.view, View::Rooms { .. })
        && let Some(Selection { room, .. }) = &request.selected
        && let Some(index) = content
            .room_rows
            .iter()
            .position(|index| content.rooms[*index].info.id == *room)
    {
        content.selected = index;
    }
    for message in &content.messages {
        if let Some(root) = &message.thread {
            let key = (message.room_id.clone(), root.clone());
            if let std::collections::btree_map::Entry::Vacant(entry) = content.roots.entry(key) {
                entry.insert(reader.message(&message.room_id, root)?);
            }
        }
    }
    Ok(content)
}

fn load_timeline(
    reader: &Reader,
    request: &Request,
    content: &mut Content,
    room: &OwnedRoomId,
    root: Option<&OwnedEventId>,
) -> Result<()> {
    let revised = request
        .visible
        .is_some_and(|visible| visible != reader.revision);
    let nav = if revised {
        request
            .selected
            .as_ref()
            .filter(|selection| selection.room == *room)
            .and_then(|selection| selection.event.clone())
            .map_or(Navigation::Start, Navigation::Anchor)
    } else {
        request.navigation.clone()
    };
    let root_message = root
        .map(|root| reader.message(room, root))
        .transpose()?
        .flatten();
    if let Some(root) = root {
        content
            .roots
            .insert((room.clone(), root.clone()), root_message.clone());
    }

    if let Navigation::Anchor(id) = &nav
        && root != Some(id)
        && let Some(anchor) = reader.message(room, id)?
        && root.is_none_or(|root| anchor.thread.as_ref() == Some(root))
    {
        let (mut before, _) = reader.timeline(room, root.map(|id| &**id), Page::Before(&anchor))?;
        let (mut after, more_after) =
            reader.timeline(room, root.map(|id| &**id), Page::After(&anchor))?;
        let half = PAGE_SIZE as usize / 2;
        content.previous = before.len() > half;
        content.next = more_after || after.len() > half;
        if content.previous {
            before.drain(..before.len() - half);
        } else if let Some(root_message) = root_message {
            before.insert(0, root_message);
        }
        after.truncate(half);
        content.selected = before.len();
        before.push(anchor);
        before.extend(after);
        content.messages = before;
        return Ok(());
    }

    let page = match &nav {
        Navigation::Before(anchor) => Page::Before(anchor),
        Navigation::After(anchor) => Page::After(anchor),
        _ if root.is_some() => Page::First,
        _ => Page::Last,
    };
    let (mut messages, more) = reader.timeline(room, root.map(|id| &**id), page)?;
    match page {
        Page::Before(_) => {
            content.previous = more;
            content.next = true;
        }
        Page::After(_) => {
            content.previous = true;
            content.next = more;
        }
        Page::First => content.next = more,
        Page::Last => content.previous = more,
    }
    if !content.previous
        && let Some(root_message) = root_message
    {
        messages.insert(0, root_message);
    }
    if matches!(page, Page::Last | Page::Before(_)) {
        content.selected = messages.len().saturating_sub(1);
    }
    content.messages = messages;
    Ok(())
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Pane {
    List,
    Detail,
}

#[derive(Clone, Copy)]
enum InputKind {
    Search,
    RoomSearch,
    RoomFilter,
    Sender,
}

struct Input {
    kind: InputKind,
    text: String,
    cursor: usize,
}

impl Input {
    fn handle(&mut self, key: KeyCode) {
        let before = self.text[..self.cursor]
            .grapheme_indices(true)
            .next_back()
            .map(|(i, _)| i);
        let after = self.text[self.cursor..]
            .graphemes(true)
            .next()
            .map(|g| self.cursor + g.len());
        match key {
            KeyCode::Left => self.cursor = before.unwrap_or(0),
            KeyCode::Right => self.cursor = after.unwrap_or(self.text.len()),
            KeyCode::Home => self.cursor = 0,
            KeyCode::End => self.cursor = self.text.len(),
            KeyCode::Backspace => {
                if let Some(before) = before {
                    self.text.replace_range(before..self.cursor, "");
                    self.cursor = before;
                }
            }
            KeyCode::Delete => {
                if let Some(after) = after {
                    self.text.replace_range(self.cursor..after, "")
                }
            }
            KeyCode::Char(c) if !c.is_control() && self.text.len() + c.len_utf8() <= 4096 => {
                self.text.insert(self.cursor, c);
                self.cursor += c.len_utf8();
                if !self
                    .text
                    .grapheme_indices(true)
                    .any(|(i, _)| i == self.cursor)
                    && self.cursor < self.text.len()
                {
                    self.cursor = self
                        .text
                        .grapheme_indices(true)
                        .find(|(i, _)| *i > self.cursor)
                        .map_or(self.text.len(), |(i, _)| i);
                }
            }
            _ => {}
        }
    }
}

struct App {
    view: View,
    history: Vec<(View, Navigation, Option<Selection>)>,
    navigation: Navigation,
    content: Content,
    input: Option<Input>,
    selection: Option<Selection>,
    index: usize,
    pane: Pane,
    detail_scroll: u16,
    id: u64,
    pending: bool,
    status: String,
    failed: bool,
    sender: Option<String>,
}

impl Default for App {
    fn default() -> Self {
        Self {
            view: View::Rooms {
                filter: String::new(),
            },
            history: Vec::new(),
            navigation: Navigation::Start,
            content: Content::default(),
            input: None,
            selection: None,
            index: 0,
            pane: Pane::List,
            detail_scroll: 0,
            id: 0,
            pending: false,
            status: String::new(),
            failed: false,
            sender: None,
        }
    }
}

impl App {
    fn request(&mut self, worker: &mpsc::Sender<Request>, poll: bool) -> Result<()> {
        self.id += 1;
        self.pending = true;
        worker
            .send(Request {
                id: self.id,
                view: self.view.clone(),
                navigation: self.navigation.clone(),
                selected: self.selection.clone(),
                visible: self.content.revision,
                poll,
            })
            .map_err(|_| anyhow::anyhow!("index worker stopped"))
    }

    fn receive(&mut self, id: u64, reply: Reply) {
        if id != self.id {
            return;
        }
        self.pending = false;
        match reply {
            Reply::Changed(content) => {
                if self.failed {
                    self.status.clear();
                }
                self.failed = false;
                let index = content.selected;
                self.content = *content;
                if matches!(self.view, View::Search { .. }) {
                    self.navigation = Navigation::Ranked(self.content.offset);
                }
                self.select(index);
            }
            Reply::Unchanged => {}
            Reply::Error(display) => {
                self.content = Content::default();
                self.index = 0;
                self.status = sanitize(&display);
                self.failed = true;
            }
        }
    }

    fn enter(
        &mut self,
        view: View,
        navigation: Navigation,
        worker: &mpsc::Sender<Request>,
    ) -> Result<()> {
        self.history.push((
            self.view.clone(),
            self.navigation.clone(),
            self.selection.clone(),
        ));
        self.show(view, navigation, None, worker)
    }

    fn show(
        &mut self,
        view: View,
        navigation: Navigation,
        selection: Option<Selection>,
        worker: &mpsc::Sender<Request>,
    ) -> Result<()> {
        self.view = view;
        self.navigation = navigation;
        self.selection = selection;
        self.content.messages.clear();
        self.content.room_rows.clear();
        self.content.roots.clear();
        self.content.next = false;
        self.content.previous = false;
        self.pane = Pane::List;
        self.detail_scroll = 0;
        self.status.clear();
        self.request(worker, false)
    }

    fn select(&mut self, index: usize) {
        let len = self.len();
        self.index = index.min(len.saturating_sub(1));
        let old = self.selection.take();
        self.selection = self.message().map(|msg| Selection {
            room: msg.room_id.clone(),
            event: Some(msg.event_id.clone()),
        });
        if matches!(self.view, View::Rooms { .. })
            && let Some(room) = self.room_selection()
        {
            self.selection = Some(Selection {
                room: room.info.id.clone(),
                event: None,
            });
        }
        if old != self.selection {
            self.detail_scroll = 0;
        }
    }

    fn len(&self) -> usize {
        if matches!(self.view, View::Rooms { .. }) {
            self.content.room_rows.len()
        } else {
            self.content.messages.len()
        }
    }

    fn message(&self) -> Option<&Message> {
        self.content.messages.get(self.index)
    }

    fn room_selection(&self) -> Option<&Room> {
        self.content
            .room_rows
            .get(self.index)
            .map(|index| &self.content.rooms[*index])
    }

    fn room_id(&self) -> Option<&OwnedRoomId> {
        self.message()
            .map(|msg| &msg.room_id)
            .or_else(|| self.room_selection().map(|room| &room.info.id))
            .or_else(|| self.view.room())
    }

    fn start_input(&mut self, kind: InputKind) {
        let text = match (&kind, &self.view) {
            (InputKind::Search | InputKind::RoomSearch, View::Search { text, .. }) => text.clone(),
            (InputKind::RoomFilter, View::Rooms { filter }) => filter.clone(),
            (InputKind::Sender, _) => self.sender.clone().unwrap_or_default(),
            _ => String::new(),
        };
        self.input = Some(Input {
            kind,
            cursor: text.len(),
            text,
        });
    }

    fn apply_input(&mut self, input: Input, worker: &mpsc::Sender<Request>) -> Result<()> {
        let text = input.text.trim().to_owned();
        match input.kind {
            InputKind::Search | InputKind::RoomSearch => {
                let room = matches!(input.kind, InputKind::RoomSearch)
                    .then(|| self.room_id().cloned())
                    .flatten();
                self.enter(
                    View::Search {
                        text,
                        room,
                        sender: self.sender.clone(),
                    },
                    Navigation::Start,
                    worker,
                )
            }
            InputKind::RoomFilter => self.show(
                View::Rooms { filter: text },
                Navigation::Start,
                self.selection.clone(),
                worker,
            ),
            InputKind::Sender => {
                if !text.is_empty() && matrix_sdk::ruma::UserId::parse(&text).is_err() {
                    self.status = "Enter a Matrix user ID such as @name:server.".into();
                    return Ok(());
                }
                self.sender = (!text.is_empty()).then_some(text);
                let view = match &self.view {
                    View::Search { text, room, .. } => View::Search {
                        text: text.clone(),
                        room: room.clone(),
                        sender: self.sender.clone(),
                    },
                    _ => View::Search {
                        text: String::new(),
                        room: None,
                        sender: self.sender.clone(),
                    },
                };
                self.enter(view, Navigation::Start, worker)
            }
        }
    }

    fn page(&mut self, forward: bool, worker: &mpsc::Sender<Request>) -> Result<()> {
        if self.pending
            || !(if forward {
                self.content.next
            } else {
                self.content.previous
            })
        {
            return Ok(());
        }
        self.navigation = if matches!(self.view, View::Search { .. }) {
            let offset = self.content.offset;
            Navigation::Ranked(if forward {
                offset.saturating_add(PAGE_SIZE)
            } else {
                offset.saturating_sub(PAGE_SIZE)
            })
        } else if forward {
            Navigation::After(Box::new(self.content.messages.last().unwrap().clone()))
        } else {
            Navigation::Before(Box::new(self.content.messages.first().unwrap().clone()))
        };
        self.selection = None;
        self.request(worker, false)
    }

    fn key(&mut self, key: KeyEvent, worker: &mpsc::Sender<Request>) -> Result<bool> {
        if key.kind == KeyEventKind::Release {
            return Ok(false);
        }
        if key.code == KeyCode::Char('c') && key.modifiers.contains(KeyModifiers::CONTROL) {
            return Ok(true);
        }
        if let Some(mut input) = self.input.take() {
            match key.code {
                KeyCode::Esc => {}
                KeyCode::Enter => self.apply_input(input, worker)?,
                code => {
                    input.handle(code);
                    self.input = Some(input);
                }
            }
            return Ok(false);
        }

        match key.code {
            KeyCode::Char('q') => return Ok(true),
            KeyCode::Esc | KeyCode::Backspace => {
                if self.pane == Pane::Detail {
                    self.pane = Pane::List;
                } else if let Some((view, navigation, selection)) = self.history.pop() {
                    self.show(view, navigation, selection, worker)?;
                }
            }
            KeyCode::Tab => {
                if !matches!(self.view, View::Rooms { .. }) {
                    self.pane = if self.pane == Pane::List {
                        Pane::Detail
                    } else {
                        Pane::List
                    };
                }
            }
            KeyCode::Char('/') => self.start_input(InputKind::Search),
            KeyCode::Char('s') if self.room_id().is_some() => {
                self.start_input(InputKind::RoomSearch)
            }
            KeyCode::Char('F') if matches!(self.view, View::Rooms { .. }) => {
                self.start_input(InputKind::RoomFilter)
            }
            KeyCode::Char('f') => self.start_input(InputKind::Sender),
            KeyCode::Char('g') => self.enter(
                View::Rooms {
                    filter: String::new(),
                },
                Navigation::Start,
                worker,
            )?,
            KeyCode::F(5) => self.request(worker, false)?,
            KeyCode::Down | KeyCode::Char('j') if self.pane == Pane::Detail => {
                self.detail_scroll = self
                    .detail_scroll
                    .saturating_add(1)
                    .min(self.detail_limit());
            }
            KeyCode::Up | KeyCode::Char('k') if self.pane == Pane::Detail => {
                self.detail_scroll = self.detail_scroll.saturating_sub(1)
            }
            KeyCode::Down | KeyCode::Char('j') => {
                if self.index + 1 >= self.len() && self.content.next {
                    self.page(true, worker)?;
                } else {
                    self.select(self.index.saturating_add(1));
                }
            }
            KeyCode::Up | KeyCode::Char('k') => {
                if self.index == 0 && self.content.previous {
                    self.page(false, worker)?;
                } else {
                    self.select(self.index.saturating_sub(1));
                }
            }
            KeyCode::PageDown if self.pane == Pane::Detail => {
                self.detail_scroll = self
                    .detail_scroll
                    .saturating_add(10)
                    .min(self.detail_limit())
            }
            KeyCode::PageUp if self.pane == Pane::Detail => {
                self.detail_scroll = self.detail_scroll.saturating_sub(10)
            }
            KeyCode::PageDown => self.page(true, worker)?,
            KeyCode::PageUp => self.page(false, worker)?,
            KeyCode::Enter => {
                if let Some(room) = self.room_selection() {
                    self.enter(
                        View::Timeline(room.info.id.clone()),
                        Navigation::Start,
                        worker,
                    )?;
                } else if self.message().is_some() {
                    self.pane = Pane::Detail;
                }
            }
            KeyCode::Char('r') => {
                if let Some(message) = self.message() {
                    self.enter(
                        View::Timeline(message.room_id.clone()),
                        Navigation::Anchor(message.event_id.clone()),
                        worker,
                    )?;
                }
            }
            KeyCode::Char('t') => {
                if let Some(message) = self.message()
                    && let Some(root) = &message.thread
                {
                    self.enter(
                        View::Thread {
                            room: message.room_id.clone(),
                            root: root.clone(),
                        },
                        Navigation::Anchor(message.event_id.clone()),
                        worker,
                    )?;
                }
            }
            KeyCode::Char('y') => {
                if let Some(url) = self.message_url() {
                    let mut stdout = io::stdout().lock();
                    write!(stdout, "\x1b]52;c;{}\x1b\\", STANDARD.encode(url))?;
                    stdout.flush()?;
                    self.status = "Permalink sent to the terminal clipboard.".into();
                }
            }
            _ => {}
        }
        Ok(false)
    }

    fn message_url(&self) -> Option<String> {
        let message = self.message()?;
        let room = self.content.room(&message.room_id)?;
        Some(room.permalink(&message.event_id))
    }

    fn detail_limit(&self) -> u16 {
        self.message().map_or(0, |msg| {
            msg.body
                .len()
                .saturating_add(20)
                .try_into()
                .unwrap_or(u16::MAX)
        })
    }
}

fn short(text: &str, limit: usize) -> String {
    let text = sanitize(&text.chars().take(limit * 8).collect::<String>());
    let mut graphemes = text.graphemes(true);
    let mut snippet = graphemes
        .by_ref()
        .take(limit)
        .collect::<String>()
        .replace(['\n', '\t'], " ");
    if graphemes.next().is_some() {
        snippet.push('…');
    }
    snippet
}

fn time(timestamp: i64) -> String {
    chrono::DateTime::from_timestamp_millis(timestamp)
        .map(|time| time.format("%Y-%m-%d %H:%M UTC").to_string())
        .unwrap_or_else(|| format!("{timestamp} ms"))
}

fn thread_label(content: &Content, room: &OwnedRoomId, root: &OwnedEventId) -> String {
    content
        .roots
        .get(&(room.clone(), root.clone()))
        .and_then(Option::as_ref)
        .map_or_else(
            || format!("Root unavailable · {root}"),
            |msg| format!("{} · {root}", short(msg.description(), 54)),
        )
}

fn body_lines(app: &App) -> String {
    if let Some(room) = app.room_selection() {
        return format!(
            "{}\n{}\n{} · {}\n\nEnter to browse room messages.",
            sanitize(room.label()),
            room.info.id,
            room.info.membership.as_str(),
            room.status
        );
    }
    let Some(message) = app.message() else {
        return if app.pending {
            "Loading local history…".into()
        } else if app.failed {
            "Local search unavailable".into()
        } else {
            match app.view {
                View::Rooms { .. } => "No rooms match.".into(),
                View::Search { .. } => "No messages match.".into(),
                View::Timeline(_) => "No local messages in this room.".into(),
                View::Thread { .. } => "No local messages in this thread.".into(),
            }
        };
    };
    let room = app.content.room(&message.room_id);
    let mut lines = vec![format!(
        "Room  {} · {}",
        room.map_or_else(
            || message.room_id.to_string(),
            |room| sanitize(room.label())
        ),
        message.room_id
    )];
    if let Some(root) = &message.thread {
        lines.push(format!(
            "Thread  {}",
            thread_label(&app.content, &message.room_id, root)
        ));
    } else {
        lines.push("Thread  Room timeline".into());
    }
    lines.push(format!(
        "From  {} · {}{}",
        short(&message.sender, 256),
        time(message.timestamp),
        if message.edited { " · edited" } else { "" }
    ));
    if let Some(url) = app.message_url() {
        lines.push(format!("Message URL  {url}"));
    }
    if let Some((root, room)) = message.thread.as_ref().zip(room) {
        lines.push(format!("Thread URL  {}", room.permalink(root)));
    }
    if let Some(reply_to) = &message.reply_to {
        lines.push(format!("Reply to  {reply_to}"));
    }
    if room.is_some_and(|room| room.incomplete) {
        lines.push("The archive has incomplete history for this room.".into());
    }
    lines.push(String::new());
    lines.push(message.description().to_owned());
    lines.join("\n")
}

fn title(app: &App) -> String {
    match &app.view {
        View::Rooms { filter } if filter.is_empty() => "Rooms".into(),
        View::Rooms { filter } => format!("Rooms matching {}", short(filter, 42)),
        View::Timeline(room) => app
            .content
            .room(room)
            .map_or_else(|| room.to_string(), |room| sanitize(room.label())),
        View::Thread { room, root } => {
            let room_label = app
                .content
                .room(room)
                .map_or_else(|| room.to_string(), |room| sanitize(room.label()));
            format!(
                "{room_label} / Thread {}",
                thread_label(&app.content, room, root)
            )
        }
        View::Search { text, room, sender } => {
            let scope = room
                .as_ref()
                .map(|id| {
                    app.content
                        .room(id)
                        .map_or_else(|| id.to_string(), |room| sanitize(room.label()))
                })
                .unwrap_or_else(|| "all rooms".into());
            let sender = sender
                .as_ref()
                .map_or(String::new(), |id| format!(" · {}", short(id, 48)));
            format!("Search · {scope}{sender} · {}", short(text, 48))
        }
    }
}

fn list(app: &App) -> List<'static> {
    let rows = if matches!(app.view, View::Rooms { .. }) {
        app.content
            .room_rows
            .iter()
            .map(|index| {
                let room = &app.content.rooms[*index];
                ListItem::new(format!(
                    "{}\n{} · {}{}",
                    short(room.label(), 100),
                    room.info.id,
                    room.info.membership.as_str(),
                    if room.incomplete { " · partial" } else { "" }
                ))
            })
            .collect::<Vec<_>>()
    } else {
        app.content
            .messages
            .iter()
            .map(|message| {
                let room = app
                    .content
                    .room(&message.room_id)
                    .map_or(message.room_id.as_str(), Room::label);
                let thread = message.thread.as_ref().map_or(String::new(), |root| {
                    if root == &message.event_id {
                        " · thread root".into()
                    } else {
                        format!(" · thread {}", short(root.as_str(), 52))
                    }
                });
                ListItem::new(format!(
                    "{} · {}{thread}\n{}",
                    short(room, 64),
                    time(message.timestamp),
                    short(message.description(), 180)
                ))
            })
            .collect()
    };
    List::new(rows)
        .block(Block::default().borders(Borders::ALL).title(title(app)))
        .highlight_style(SELECTED)
}

fn render(frame: &mut Frame<'_>, app: &App) {
    let size = frame.area();
    let compact = size.width < 100;
    let sections = Layout::vertical([
        Constraint::Min(1),
        Constraint::Length(if compact { 5 } else { 4 }),
    ])
    .split(size);
    let help = if matches!(app.view, View::Rooms { .. }) {
        "↑↓ Select  Enter Open  F Filter rooms  / Search  s Search room  f Sender  F5 Refresh  q Quit"
    } else if app.pane == Pane::Detail {
        "↑↓ Scroll  Tab List  y Copy URL  Esc Back  q Quit"
    } else {
        "↑↓ Select  PgUp/PgDn Page  Enter Details  r Room  t Thread  / Search  s Search room  f Sender  g Rooms  y Copy URL  F5 Refresh  q Quit"
    };
    let footer = Layout::vertical([Constraint::Min(1), Constraint::Length(2)]).split(sections[1]);
    frame.render_widget(Paragraph::new(help).wrap(Wrap { trim: true }), footer[0]);
    if let Some(input) = &app.input {
        let label = match input.kind {
            InputKind::Search => "Search",
            InputKind::RoomSearch => "Search room",
            InputKind::RoomFilter => "Filter rooms",
            InputKind::Sender => "Sender (empty to clear)",
        };
        let heading = format!("{label} · Enter apply · Esc cancel");
        let before = &input.text[..input.cursor];
        let after = &input.text[input.cursor..];
        let width = (footer[1].width as usize).saturating_sub(1);
        let start = before
            .grapheme_indices(true)
            .rev()
            .scan(0, |used, (index, g)| {
                *used += unicode_width::UnicodeWidthStr::width(g);
                (*used <= width).then_some(index)
            })
            .last()
            .unwrap_or(before.len());
        frame.render_widget(
            Paragraph::new(vec![
                ratatui::text::Line::raw(heading),
                ratatui::text::Line::from(vec![
                    ratatui::text::Span::raw(&before[start..]),
                    ratatui::text::Span::styled("▏", Style::new().add_modifier(Modifier::BOLD)),
                    ratatui::text::Span::raw(after),
                ]),
            ]),
            footer[1],
        );
    } else {
        let status = if app.pending && app.status.is_empty() {
            "Reading local index…"
        } else {
            &app.status
        };
        frame.render_widget(Paragraph::new(status).wrap(Wrap { trim: true }), footer[1]);
    }

    let detail = Paragraph::new(body_lines(app))
        .block(Block::default().borders(Borders::ALL).title("Details"))
        .wrap(Wrap { trim: false })
        .scroll((app.detail_scroll, 0));
    let mut selection = ListState::default().with_selected((app.len() != 0).then_some(app.index));
    if compact {
        if app.pane == Pane::Detail {
            frame.render_widget(detail, sections[0]);
        } else {
            frame.render_stateful_widget(list(app), sections[0], &mut selection);
        }
    } else if matches!(app.view, View::Rooms { .. }) {
        let panes = Layout::horizontal([Constraint::Percentage(44), Constraint::Percentage(56)])
            .split(sections[0]);
        frame.render_stateful_widget(list(app), panes[0], &mut selection);
        frame.render_widget(detail, panes[1]);
    } else {
        let panes = Layout::horizontal([
            Constraint::Percentage(20),
            Constraint::Percentage(33),
            Constraint::Percentage(47),
        ])
        .split(sections[0]);
        let current = app.room_id().and_then(|id| {
            app.content
                .rooms
                .iter()
                .position(|room| room.info.id == *id)
        });
        let mut room_selection = ListState::default().with_selected(current);
        let rooms = app
            .content
            .rooms
            .iter()
            .map(|room| ListItem::new(short(room.label(), 55)));
        frame.render_stateful_widget(
            List::new(rooms)
                .block(Block::default().borders(Borders::ALL).title("Rooms · g"))
                .highlight_style(SELECTED),
            panes[0],
            &mut room_selection,
        );
        frame.render_stateful_widget(list(app), panes[1], &mut selection);
        frame.render_widget(detail, panes[2]);
    }
}

struct Screen;

impl Screen {
    fn enter() -> Result<Self> {
        enable_raw_mode()?;
        let guard = Self;
        execute!(io::stdout(), EnterAlternateScreen, crossterm::cursor::Hide)?;
        Ok(guard)
    }

    fn restore() {
        let _ = disable_raw_mode();
        let _ = execute!(io::stdout(), LeaveAlternateScreen, crossterm::cursor::Show);
    }
}

impl Drop for Screen {
    fn drop(&mut self) {
        if !std::thread::panicking() {
            Self::restore();
        }
    }
}

pub fn run(root: &Path, account: Option<&str>) -> Result<()> {
    ensure!(
        io::stdin().is_terminal() && io::stdout().is_terminal(),
        "the TUI requires an interactive terminal"
    );
    let mut app = App::default();
    let (requests, input) = mpsc::channel();
    let (output, replies) = mpsc::channel();
    let root = root.to_owned();
    let account = account.map(str::to_owned);
    std::thread::Builder::new()
        .name("xapian-reader".into())
        .spawn(move || {
            Worker {
                root,
                account,
                reader: None,
                rooms: Arc::default(),
            }
            .run(input, output);
        })?;
    app.request(&requests, false)?;
    let interrupted = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let signal = signal_hook::flag::register(signal_hook::consts::SIGINT, interrupted.clone())?;
    let previous = std::panic::take_hook();
    let ui_thread = std::thread::current().id();
    std::panic::set_hook(Box::new(move |info| {
        if std::thread::current().id() == ui_thread {
            Screen::restore();
        }
        previous(info);
    }));
    let result = (|| {
        let _screen = Screen::enter()?;
        let mut terminal = Terminal::new(CrosstermBackend::new(io::stdout()))?;
        interact(&mut terminal, &mut app, &requests, &replies, &interrupted)
    })();
    signal_hook::low_level::unregister(signal);
    result
}

fn interact(
    terminal: &mut Terminal<CrosstermBackend<Stdout>>,
    app: &mut App,
    requests: &mpsc::Sender<Request>,
    replies: &mpsc::Receiver<(u64, Reply)>,
    interrupted: &std::sync::atomic::AtomicBool,
) -> Result<()> {
    let mut last_check = Instant::now();
    let mut dirty = true;
    loop {
        if interrupted.load(std::sync::atomic::Ordering::Relaxed) {
            break;
        }
        loop {
            match replies.try_recv() {
                Ok((id, reply)) => {
                    dirty |= !matches!(reply, Reply::Unchanged);
                    app.receive(id, reply);
                }
                Err(mpsc::TryRecvError::Empty) => break,
                Err(mpsc::TryRecvError::Disconnected) => anyhow::bail!("index reader stopped"),
            }
        }
        if !app.pending && last_check.elapsed() >= REFRESH {
            last_check = Instant::now();
            app.request(requests, true)?;
        }
        if dirty {
            terminal.draw(|frame| render(frame, app))?;
            dirty = false;
        }
        if event::poll(POLL)? {
            match event::read()? {
                Event::Key(key) => {
                    if app.key(key, requests)? {
                        break;
                    }
                    dirty = true;
                }
                Event::Resize(_, _) => dirty = true,
                _ => {}
            }
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use ratatui::backend::TestBackend;

    use crate::{
        matrix::{EventStatus, Membership, RoomInfo},
        search::Room,
    };

    use super::*;

    fn conversation() -> App {
        let room: OwnedRoomId = "!room:example.test".try_into().unwrap();
        let root: OwnedEventId = "$root".try_into().unwrap();
        let message = Message {
            room_id: room.clone(),
            event_id: "$reply".try_into().unwrap(),
            sender: "@alice:example.test".into(),
            timestamp: 6,
            body: "A reply in the thread".into(),
            status: EventStatus::Readable,
            thread: Some(root.clone()),
            reply_to: None,
            edited: false,
            attachment: false,
        };
        let mut app = App {
            view: View::Timeline(room.clone()),
            content: Content {
                rooms: Arc::new(vec![Room {
                    info: RoomInfo {
                        id: room.clone(),
                        name: Some("\x1bRoom name".into()),
                        membership: Membership::Left,
                        via: vec![],
                        space_children: Vec::new(),
                        member_names: Default::default(),
                    },
                    status: "partial".into(),
                    incomplete: true,
                }]),
                messages: vec![message],
                ..Content::default()
            },
            ..App::default()
        };
        app.content.roots.insert((room, root), None);
        app.select(0);
        app
    }

    fn screen(app: &App, width: u16) -> String {
        let mut terminal = Terminal::new(TestBackend::new(width, 24)).unwrap();
        terminal.draw(|frame| render(frame, app)).unwrap();
        terminal
            .backend()
            .buffer()
            .content
            .chunks(width as usize)
            .map(|row| row.iter().map(|cell| cell.symbol()).collect::<String>())
            .collect::<Vec<_>>()
            .join("\n")
    }

    #[test]
    fn shows_room_thread_and_separate_message_links_in_both_layouts() {
        let mut app = conversation();
        let details = body_lines(&app);
        let room = &app.content.rooms[0];
        let event = app.message().unwrap();
        let message_url = room.permalink(&event.event_id);
        let root_url = room.permalink(event.thread.as_deref().unwrap());
        assert_ne!(message_url, root_url);
        assert!(details.contains(&format!("Message URL  {message_url}")));
        assert!(details.contains(&format!("Thread URL  {root_url}")));
        assert!(details.contains("Root unavailable"));
        assert!(!details.contains('\x1b'));
        assert!(screen(&app, 150).contains(&message_url));
        app.pane = Pane::Detail;
        let narrow = screen(&app, 40);
        assert!(narrow.contains("Room name"));
        assert!(narrow.contains("Message URL"));
        assert!(narrow.contains("Thread URL"));
    }

    #[test]
    fn keys_open_thread_and_discard_stale_responses() {
        let mut app = conversation();
        let (sender, receiver) = mpsc::channel();
        assert!(
            !app.key(
                KeyEvent::new(KeyCode::Char('t'), KeyModifiers::NONE),
                &sender
            )
            .unwrap()
        );
        let request = receiver.recv().unwrap();
        assert!(matches!(request.view, View::Thread { .. }));
        assert!(matches!(request.navigation, Navigation::Anchor(ref id) if id == "$reply"));
        app.receive(request.id - 1, Reply::Error("stale response".into()));
        assert!(app.pending);
        app.receive(request.id, Reply::Error("index no longer current".into()));
        assert!(app.content.messages.is_empty());
        assert!(app.failed);
        app.key(KeyEvent::new(KeyCode::Esc, KeyModifiers::NONE), &sender)
            .unwrap();
        assert!(matches!(receiver.recv().unwrap().view, View::Timeline(_)));
    }

    #[test]
    fn query_editing_moves_by_grapheme() {
        let text = "x👩‍🔬z".to_string();
        let mut input = Input {
            kind: InputKind::Search,
            cursor: text.len(),
            text,
        };
        input.handle(KeyCode::Left);
        input.handle(KeyCode::Backspace);
        assert_eq!(input.text, "xz");
        input.handle(KeyCode::Char('é'));
        assert_eq!(input.text, "xéz");
    }
}
