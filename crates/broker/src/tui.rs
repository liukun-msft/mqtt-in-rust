use crate::events::{BrokerEvent, EventBus};
use anyhow::Result;
use bytes::Bytes;
use crossterm::event::{self, Event, KeyCode, KeyEvent, KeyEventKind, KeyModifiers};
use crossterm::execute;
use crossterm::terminal::{
    EnterAlternateScreen, LeaveAlternateScreen, disable_raw_mode, enable_raw_mode,
};
use mqtt_codec::{Properties, ProtocolVersion, QoS};
use ratatui::backend::CrosstermBackend;
use ratatui::layout::{Constraint, Direction, Layout, Rect};
use ratatui::style::{Color, Modifier, Style};
use ratatui::text::{Line, Span};
use ratatui::widgets::{
    Block, Borders, Cell, Clear, Paragraph, Row, Sparkline, Table, TableState, Tabs, Wrap,
};
use ratatui::{Frame, Terminal};
use std::collections::{BTreeMap, VecDeque};
use std::fmt::Write as _;
use std::io::{self, Stdout};
use std::net::SocketAddr;
use std::time::{Duration, Instant};
use tokio::sync::broadcast;

const MAX_DISPLAY_MESSAGES: usize = 2000;
const SPARKLINE_BUCKETS: usize = 60;

/// Active view tab inside the TUI dashboard.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TuiTab {
    Messages = 0,
    Clients = 1,
    Topics = 2,
}

impl TuiTab {
    #[must_use]
    pub const fn next(self) -> Self {
        match self {
            Self::Messages => Self::Clients,
            Self::Clients => Self::Topics,
            Self::Topics => Self::Messages,
        }
    }

    #[must_use]
    pub const fn prev(self) -> Self {
        match self {
            Self::Messages => Self::Topics,
            Self::Clients => Self::Messages,
            Self::Topics => Self::Clients,
        }
    }
}

#[derive(Debug, Clone)]
pub struct ClientView {
    pub client_id: String,
    pub peer_addr: SocketAddr,
    pub protocol_version: ProtocolVersion,
    pub keep_alive: u16,
    pub online: bool,
    pub subscriptions: BTreeMap<String, QoS>,
}

#[derive(Debug, Clone)]
pub struct MessageView {
    pub seq: u64,
    pub elapsed_secs: f64,
    pub client_id: String,
    pub topic: String,
    pub qos: QoS,
    pub retain: bool,
    pub payload: Bytes,
    pub properties: Properties,
    pub matched_subscribers: usize,
}

#[derive(Debug, Default)]
struct TopicNode {
    children: BTreeMap<String, TopicNode>,
    message_count: u64,
    retained: bool,
    last_payload: Option<Bytes>,
    last_qos: Option<QoS>,
}

impl TopicNode {
    fn record(&mut self, levels: &[&str], payload: &Bytes, qos: QoS, retain: bool) {
        self.message_count += 1;
        if let Some((&head, tail)) = levels.split_first() {
            let child = self.children.entry(head.to_owned()).or_default();
            child.record(tail, payload, qos, retain);
        } else {
            if retain {
                self.retained = !payload.is_empty();
            }
            self.last_payload = Some(payload.clone());
            self.last_qos = Some(qos);
        }
    }

    fn flatten<'a>(&'a self, prefix: &str, depth: usize, out: &mut Vec<FlatTopicRow<'a>>) {
        for (segment, node) in &self.children {
            let full_topic = if prefix.is_empty() {
                segment.clone()
            } else {
                format!("{prefix}/{segment}")
            };
            out.push(FlatTopicRow {
                full_topic: full_topic.clone(),
                segment: segment.as_str(),
                depth,
                message_count: node.message_count,
                retained: node.retained,
                last_payload: node.last_payload.as_ref(),
                last_qos: node.last_qos,
            });
            node.flatten(&full_topic, depth + 1, out);
        }
    }
}

struct FlatTopicRow<'a> {
    full_topic: String,
    segment: &'a str,
    depth: usize,
    message_count: u64,
    retained: bool,
    last_payload: Option<&'a Bytes>,
    last_qos: Option<QoS>,
}

/// Pure, decoupled TUI state machine driven solely by `BrokerEvent`s and key events.
pub struct TuiState {
    pub listen_addr: SocketAddr,
    pub ws_addr: Option<SocketAddr>,
    pub tls: bool,
    pub started_at: Instant,
    pub active_tab: TuiTab,
    pub paused: bool,
    pub force_hex: bool,
    pub hide_sys: bool,
    pub show_help: bool,
    pub filter_input: String,
    pub editing_filter: bool,
    pub total_messages: u64,
    pub total_bytes: u64,
    pub lagged_events: u64,
    throughput_history: VecDeque<u64>,
    current_sec_msgs: u64,
    last_bucket_sec: u64,
    next_seq: u64,
    clients: BTreeMap<String, ClientView>,
    messages: VecDeque<MessageView>,
    topic_root: TopicNode,
    selected_message: usize,
    selected_client: usize,
    selected_topic: usize,
}

impl TuiState {
    #[must_use]
    pub fn new(listen_addr: SocketAddr, ws_addr: Option<SocketAddr>, tls: bool) -> Self {
        let mut throughput_history = VecDeque::with_capacity(SPARKLINE_BUCKETS);
        throughput_history.resize(SPARKLINE_BUCKETS, 0);
        Self {
            listen_addr,
            ws_addr,
            tls,
            started_at: Instant::now(),
            active_tab: TuiTab::Messages,
            paused: false,
            force_hex: false,
            hide_sys: false,
            show_help: false,
            filter_input: String::new(),
            editing_filter: false,
            total_messages: 0,
            total_bytes: 0,
            lagged_events: 0,
            throughput_history,
            current_sec_msgs: 0,
            last_bucket_sec: 0,
            next_seq: 1,
            clients: BTreeMap::new(),
            messages: VecDeque::with_capacity(MAX_DISPLAY_MESSAGES),
            topic_root: TopicNode::default(),
            selected_message: 0,
            selected_client: 0,
            selected_topic: 0,
        }
    }

    /// Advances the per-second msg/s sparkline buckets.
    pub fn tick_throughput(&mut self) {
        let elapsed_sec = self.started_at.elapsed().as_secs();
        if elapsed_sec > self.last_bucket_sec {
            let gap = (elapsed_sec - self.last_bucket_sec).min(SPARKLINE_BUCKETS as u64);
            self.push_bucket(self.current_sec_msgs);
            self.current_sec_msgs = 0;
            for _ in 1..gap {
                self.push_bucket(0);
            }
            self.last_bucket_sec = elapsed_sec;
        }
    }

    fn push_bucket(&mut self, value: u64) {
        if self.throughput_history.len() >= SPARKLINE_BUCKETS {
            self.throughput_history.pop_front();
        }
        self.throughput_history.push_back(value);
    }

    /// Applies one `BrokerEvent` to the TUI state without ever blocking.
    pub fn apply_event(&mut self, event: BrokerEvent) {
        self.tick_throughput();
        match event {
            BrokerEvent::BrokerStarted { addr, ws_addr, tls } => {
                self.listen_addr = addr;
                self.ws_addr = ws_addr;
                self.tls = tls;
            }
            BrokerEvent::ClientConnected {
                client_id,
                peer_addr,
                protocol_version,
                clean_session,
                keep_alive,
                ..
            } => {
                let entry = self
                    .clients
                    .entry(client_id.clone())
                    .or_insert_with(|| ClientView {
                        client_id,
                        peer_addr,
                        protocol_version,
                        keep_alive,
                        online: true,
                        subscriptions: BTreeMap::new(),
                    });
                entry.peer_addr = peer_addr;
                entry.protocol_version = protocol_version;
                entry.keep_alive = keep_alive;
                entry.online = true;
                if clean_session {
                    entry.subscriptions.clear();
                }
            }
            BrokerEvent::ClientDisconnected {
                client_id,
                session_persisted,
                ..
            } => {
                if session_persisted {
                    if let Some(c) = self.clients.get_mut(&client_id) {
                        c.online = false;
                    }
                } else {
                    self.clients.remove(&client_id);
                }
            }
            BrokerEvent::SessionExpired { client_id } => {
                self.clients.remove(&client_id);
            }
            BrokerEvent::ClientSubscribed { client_id, filters } => {
                if let Some(c) = self.clients.get_mut(&client_id) {
                    for (filter, qos) in filters {
                        c.subscriptions.insert(filter, qos);
                    }
                }
            }
            BrokerEvent::ClientUnsubscribed { client_id, filters } => {
                if let Some(c) = self.clients.get_mut(&client_id) {
                    for filter in filters {
                        c.subscriptions.remove(&filter);
                    }
                }
            }
            BrokerEvent::MessagePublished {
                client_id,
                topic,
                qos,
                retain,
                payload,
                properties,
                matched_subscribers,
            } => {
                self.total_messages += 1;
                self.total_bytes += payload.len() as u64;
                self.current_sec_msgs += 1;

                let levels: Vec<&str> = topic.split('/').collect();
                self.topic_root.record(&levels, &payload, qos, retain);

                if !self.paused {
                    let msg = MessageView {
                        seq: self.next_seq,
                        elapsed_secs: self.started_at.elapsed().as_secs_f64(),
                        client_id,
                        topic,
                        qos,
                        retain,
                        payload,
                        properties: *properties,
                        matched_subscribers,
                    };
                    self.next_seq += 1;
                    if self.messages.len() >= MAX_DISPLAY_MESSAGES {
                        self.messages.pop_front();
                    }
                    self.messages.push_back(msg);
                }
            }
            BrokerEvent::WillTriggered { .. } => {}
        }
    }

    /// Processes a terminal key event. Returns `true` when the user requests to quit.
    pub fn handle_key(&mut self, key: KeyEvent) -> bool {
        if key.kind != KeyEventKind::Press {
            return false;
        }
        if key.modifiers.contains(KeyModifiers::CONTROL) && key.code == KeyCode::Char('c') {
            return true;
        }

        if self.editing_filter {
            match key.code {
                KeyCode::Enter => self.editing_filter = false,
                KeyCode::Esc => {
                    self.filter_input.clear();
                    self.editing_filter = false;
                    self.selected_message = 0;
                }
                KeyCode::Backspace => {
                    self.filter_input.pop();
                    self.selected_message = 0;
                }
                KeyCode::Char(c) => {
                    self.filter_input.push(c);
                    self.selected_message = 0;
                }
                _ => {}
            }
            return false;
        }

        if self.show_help {
            if matches!(key.code, KeyCode::Esc | KeyCode::Char('?') | KeyCode::Enter) {
                self.show_help = false;
            } else if key.code == KeyCode::Char('q') {
                return true;
            }
            return false;
        }

        match key.code {
            KeyCode::Char('q') => return true,
            KeyCode::Char('?') => self.show_help = !self.show_help,
            KeyCode::Char('1') => self.active_tab = TuiTab::Messages,
            KeyCode::Char('2') => self.active_tab = TuiTab::Clients,
            KeyCode::Char('3') => self.active_tab = TuiTab::Topics,
            KeyCode::Tab => self.active_tab = self.active_tab.next(),
            KeyCode::BackTab => self.active_tab = self.active_tab.prev(),
            KeyCode::Char('/') => {
                self.active_tab = TuiTab::Messages;
                self.editing_filter = true;
            }
            KeyCode::Esc => {
                if !self.filter_input.is_empty() {
                    self.filter_input.clear();
                    self.selected_message = 0;
                }
            }
            KeyCode::Char(' ') => self.paused = !self.paused,
            KeyCode::Char('x') => self.force_hex = !self.force_hex,
            KeyCode::Char('s') => {
                self.hide_sys = !self.hide_sys;
                self.selected_message = 0;
            }
            KeyCode::Char('c') => {
                self.messages.clear();
                self.selected_message = 0;
            }
            KeyCode::Up | KeyCode::Char('k') => self.move_selection(-1),
            KeyCode::Down | KeyCode::Char('j') => self.move_selection(1),
            KeyCode::Home | KeyCode::Char('g') => self.set_selection(0),
            KeyCode::End | KeyCode::Char('G') => self.set_selection(usize::MAX),
            _ => {}
        }
        false
    }

    fn current_list_len(&self) -> usize {
        match self.active_tab {
            TuiTab::Messages => self.filtered_messages().len(),
            TuiTab::Clients => self.clients.len(),
            TuiTab::Topics => {
                let mut rows = Vec::new();
                self.topic_root.flatten("", 0, &mut rows);
                rows.len()
            }
        }
    }

    fn move_selection(&mut self, delta: isize) {
        let len = self.current_list_len();
        if len == 0 {
            return;
        }
        let slot = match self.active_tab {
            TuiTab::Messages => &mut self.selected_message,
            TuiTab::Clients => &mut self.selected_client,
            TuiTab::Topics => &mut self.selected_topic,
        };
        let next = (*slot as isize + delta).clamp(0, (len - 1) as isize) as usize;
        *slot = next;
    }

    fn set_selection(&mut self, idx: usize) {
        let len = self.current_list_len();
        let clamped = if len == 0 { 0 } else { idx.min(len - 1) };
        match self.active_tab {
            TuiTab::Messages => self.selected_message = clamped,
            TuiTab::Clients => self.selected_client = clamped,
            TuiTab::Topics => self.selected_topic = clamped,
        }
    }

    fn filtered_messages(&self) -> Vec<&MessageView> {
        let needle = self.filter_input.trim().to_ascii_lowercase();
        self.messages
            .iter()
            .rev() // newest first for immediate visibility
            .filter(|m| {
                if self.hide_sys && m.topic.starts_with("$SYS/") {
                    return false;
                }
                needle.is_empty()
                    || m.topic.to_ascii_lowercase().contains(&needle)
                    || m.client_id.to_ascii_lowercase().contains(&needle)
            })
            .collect()
    }

    #[must_use]
    pub fn online_client_count(&self) -> usize {
        self.clients.values().filter(|c| c.online).count()
    }

    #[must_use]
    pub fn total_subscription_count(&self) -> usize {
        self.clients.values().map(|c| c.subscriptions.len()).sum()
    }

    /// Renders the complete TUI dashboard onto `frame`.
    pub fn render(&mut self, frame: &mut Frame<'_>) {
        self.tick_throughput();

        let outer = Layout::default()
            .direction(Direction::Vertical)
            .constraints([
                Constraint::Length(4), // Top status bar + throughput sparkline
                Constraint::Length(3), // View tabs + filter indicator
                Constraint::Min(8),    // Main content
                Constraint::Length(1), // Footer shortcuts
            ])
            .split(frame.area());

        self.render_header(frame, outer[0]);
        self.render_tabs(frame, outer[1]);

        match self.active_tab {
            TuiTab::Messages => self.render_messages_tab(frame, outer[2]),
            TuiTab::Clients => self.render_clients_tab(frame, outer[2]),
            TuiTab::Topics => self.render_topics_tab(frame, outer[2]),
        }

        self.render_footer(frame, outer[3]);

        if self.show_help {
            render_help_modal(frame, frame.area());
        }
    }

    fn render_header(&self, frame: &mut Frame<'_>, area: Rect) {
        let chunks = Layout::default()
            .direction(Direction::Horizontal)
            .constraints([Constraint::Percentage(62), Constraint::Percentage(38)])
            .split(area);

        let uptime = format_duration(self.started_at.elapsed());
        let transport = if self.tls { "mqtts" } else { "mqtt" };
        let ws_part = match self.ws_addr {
            Some(ws) => {
                let scheme = if self.tls { "wss" } else { "ws" };
                format!("  {scheme}://{ws}/mqtt")
            }
            None => String::new(),
        };
        let status_span = if self.paused {
            Span::styled(
                " PAUSED ",
                Style::default()
                    .fg(Color::Black)
                    .bg(Color::Yellow)
                    .add_modifier(Modifier::BOLD),
            )
        } else {
            Span::styled(
                " LIVE ",
                Style::default()
                    .fg(Color::Black)
                    .bg(Color::Green)
                    .add_modifier(Modifier::BOLD),
            )
        };

        let online = self.online_client_count();
        let persisted_offline = self.clients.len().saturating_sub(online);
        let subs = self.total_subscription_count();

        let lines = vec![
            Line::from(vec![
                status_span,
                Span::raw(" "),
                Span::styled(
                    format!(
                        "mqtt-in-rust v{}  {transport}://{}{ws_part}",
                        env!("CARGO_PKG_VERSION"),
                        self.listen_addr
                    ),
                    Style::default()
                        .fg(Color::Cyan)
                        .add_modifier(Modifier::BOLD),
                ),
                Span::raw(format!("   Uptime: {uptime}")),
            ]),
            Line::from(vec![
                Span::styled("Clients: ", Style::default().fg(Color::Gray)),
                Span::styled(
                    format!("{online} online"),
                    Style::default()
                        .fg(Color::Green)
                        .add_modifier(Modifier::BOLD),
                ),
                Span::raw(format!(" ({persisted_offline} offline)   ")),
                Span::styled("Subs: ", Style::default().fg(Color::Gray)),
                Span::styled(format!("{subs}   "), Style::default().fg(Color::White)),
                Span::styled("Msgs: ", Style::default().fg(Color::Gray)),
                Span::styled(
                    format!("{}   ", self.total_messages),
                    Style::default().fg(Color::Yellow),
                ),
                Span::styled("Bytes: ", Style::default().fg(Color::Gray)),
                Span::styled(
                    format_bytes(self.total_bytes),
                    Style::default().fg(Color::Magenta),
                ),
            ]),
        ];

        let overview = Paragraph::new(lines).block(
            Block::default()
                .borders(Borders::ALL)
                .title(" Broker Overview "),
        );
        frame.render_widget(overview, chunks[0]);

        let mut spark_data: Vec<u64> = self.throughput_history.iter().copied().collect();
        if let Some(last) = spark_data.last_mut() {
            *last = (*last).max(self.current_sec_msgs);
        }
        let current_rate = self.current_sec_msgs;
        let sparkline = Sparkline::default()
            .block(
                Block::default()
                    .borders(Borders::ALL)
                    .title(format!(" Throughput: {current_rate} msg/s (60s) ")),
            )
            .data(&spark_data)
            .style(Style::default().fg(Color::Cyan));
        frame.render_widget(sparkline, chunks[1]);
    }

    fn render_tabs(&self, frame: &mut Frame<'_>, area: Rect) {
        let chunks = Layout::default()
            .direction(Direction::Horizontal)
            .constraints([Constraint::Percentage(55), Constraint::Percentage(45)])
            .split(area);

        let titles = vec![
            Line::from(format!(" [1] Messages ({}) ", self.messages.len())),
            Line::from(format!(" [2] Clients ({}) ", self.clients.len())),
            Line::from(" [3] Topic Tree "),
        ];
        let tabs = Tabs::new(titles)
            .select(self.active_tab as usize)
            .block(Block::default().borders(Borders::ALL).title(" Views "))
            .highlight_style(
                Style::default()
                    .fg(Color::Cyan)
                    .add_modifier(Modifier::BOLD),
            );
        frame.render_widget(tabs, chunks[0]);

        let filter_border_style = if self.editing_filter {
            Style::default().fg(Color::Yellow)
        } else {
            Style::default().fg(Color::DarkGray)
        };
        let filter_text = if self.editing_filter {
            format!("{}_", self.filter_input)
        } else if self.filter_input.is_empty() {
            "Press '/' to filter by topic or client...".to_owned()
        } else {
            self.filter_input.clone()
        };
        let filter_box = Paragraph::new(filter_text)
            .style(if self.filter_input.is_empty() && !self.editing_filter {
                Style::default().fg(Color::DarkGray)
            } else {
                Style::default().fg(Color::White)
            })
            .block(
                Block::default()
                    .borders(Borders::ALL)
                    .border_style(filter_border_style)
                    .title(if self.editing_filter {
                        " Filter (Enter=apply, Esc=clear) "
                    } else {
                        " Filter "
                    }),
            );
        frame.render_widget(filter_box, chunks[1]);
    }

    fn render_messages_tab(&mut self, frame: &mut Frame<'_>, area: Rect) {
        let chunks = Layout::default()
            .direction(Direction::Horizontal)
            .constraints([Constraint::Percentage(58), Constraint::Percentage(42)])
            .split(area);

        let filtered = self.filtered_messages();
        let selected_idx = if filtered.is_empty() {
            0
        } else {
            self.selected_message.min(filtered.len() - 1)
        };
        let selected_msg = filtered.get(selected_idx).copied().cloned();

        let header = Row::new(["#", "Time", "Client", "Topic", "QoS", "Size"])
            .style(
                Style::default()
                    .fg(Color::Yellow)
                    .add_modifier(Modifier::BOLD),
            )
            .bottom_margin(0);

        let rows: Vec<Row<'_>> = filtered
            .iter()
            .map(|m| {
                let topic_display = if m.retain {
                    format!("{} [R]", m.topic)
                } else {
                    m.topic.clone()
                };
                Row::new([
                    Cell::from(m.seq.to_string()),
                    Cell::from(format!("+{:.1}s", m.elapsed_secs)),
                    Cell::from(m.client_id.clone()),
                    Cell::from(topic_display),
                    Cell::from(m.qos.as_u8().to_string()),
                    Cell::from(format!("{}B", m.payload.len())),
                ])
            })
            .collect();

        let filtered_len = filtered.len();
        self.selected_message = selected_idx;

        let widths = [
            Constraint::Length(5),
            Constraint::Length(8),
            Constraint::Length(14),
            Constraint::Min(16),
            Constraint::Length(4),
            Constraint::Length(7),
        ];

        let mut table_state = TableState::default();
        if filtered_len > 0 {
            table_state.select(Some(selected_idx));
        }

        let table = Table::new(rows, widths)
            .header(header)
            .block(
                Block::default()
                    .borders(Borders::ALL)
                    .title(format!(" Live Messages ({filtered_len}) ")),
            )
            .row_highlight_style(
                Style::default()
                    .bg(Color::DarkGray)
                    .add_modifier(Modifier::BOLD),
            );
        frame.render_stateful_widget(table, chunks[0], &mut table_state);

        // Right pane: Payload Inspector
        let inspector = if let Some(msg) = selected_msg {
            let (kind, body) = format_payload(&msg.payload, self.force_hex);
            let mut lines = vec![
                Line::from(vec![
                    Span::styled("Topic: ", Style::default().fg(Color::Gray)),
                    Span::styled(
                        msg.topic,
                        Style::default()
                            .fg(Color::Cyan)
                            .add_modifier(Modifier::BOLD),
                    ),
                ]),
                Line::from(vec![
                    Span::styled("Client: ", Style::default().fg(Color::Gray)),
                    Span::raw(msg.client_id),
                    Span::raw(format!(
                        "   QoS: {}   Retain: {}   Matched: {}",
                        msg.qos.as_u8(),
                        msg.retain,
                        msg.matched_subscribers
                    )),
                ]),
                Line::from(vec![
                    Span::styled("Format: ", Style::default().fg(Color::Gray)),
                    Span::styled(
                        format!("[{kind}]"),
                        Style::default()
                            .fg(Color::Green)
                            .add_modifier(Modifier::BOLD),
                    ),
                    Span::raw(format!("   Size: {} bytes", msg.payload.len())),
                ]),
            ];
            if !msg.properties.is_empty() {
                let mut prop_parts = Vec::new();
                if let Some(ct) = &msg.properties.content_type {
                    prop_parts.push(format!("content-type={ct}"));
                }
                if let Some(exp) = msg.properties.message_expiry_interval {
                    prop_parts.push(format!("expiry={exp}s"));
                }
                if let Some(rt) = &msg.properties.response_topic {
                    prop_parts.push(format!("reply-to={rt}"));
                }
                if let Some(pfi) = msg.properties.payload_format_indicator {
                    prop_parts.push(format!("fmt={pfi}"));
                }
                for (k, v) in &msg.properties.user_properties {
                    prop_parts.push(format!("{k}={v}"));
                }
                if !prop_parts.is_empty() {
                    lines.push(Line::from(vec![
                        Span::styled("MQTT5: ", Style::default().fg(Color::Magenta)),
                        Span::raw(prop_parts.join("  ")),
                    ]));
                }
            }
            lines.push(Line::from("────────────────────────────────────────"));
            for l in body.lines() {
                lines.push(Line::from(l.to_owned()));
            }
            Paragraph::new(lines).wrap(Wrap { trim: false }).block(
                Block::default()
                    .borders(Borders::ALL)
                    .title(" Payload Inspector "),
            )
        } else {
            Paragraph::new("No messages yet. Publish a message to inspect its payload.")
                .style(Style::default().fg(Color::DarkGray))
                .block(
                    Block::default()
                        .borders(Borders::ALL)
                        .title(" Payload Inspector "),
                )
        };
        frame.render_widget(inspector, chunks[1]);
    }

    fn render_clients_tab(&mut self, frame: &mut Frame<'_>, area: Rect) {
        let chunks = Layout::default()
            .direction(Direction::Vertical)
            .constraints([Constraint::Percentage(65), Constraint::Percentage(35)])
            .split(area);

        let clients: Vec<&ClientView> = self.clients.values().collect();
        if !clients.is_empty() && self.selected_client >= clients.len() {
            self.selected_client = clients.len() - 1;
        }
        let selected = clients.get(self.selected_client).copied();

        let header = Row::new([
            "Client ID",
            "Status",
            "Protocol",
            "Peer Address",
            "KeepAlive",
            "Subs",
        ])
        .style(
            Style::default()
                .fg(Color::Yellow)
                .add_modifier(Modifier::BOLD),
        );

        let rows: Vec<Row<'_>> = clients
            .iter()
            .map(|c| {
                let status_cell = if c.online {
                    Cell::from("Online").style(Style::default().fg(Color::Green))
                } else {
                    Cell::from("Offline (Persisted)").style(Style::default().fg(Color::Yellow))
                };
                Row::new([
                    Cell::from(c.client_id.clone()),
                    status_cell,
                    Cell::from(format!("MQTT {}", c.protocol_version)),
                    Cell::from(c.peer_addr.to_string()),
                    Cell::from(format!("{}s", c.keep_alive)),
                    Cell::from(c.subscriptions.len().to_string()),
                ])
            })
            .collect();

        let widths = [
            Constraint::Min(18),
            Constraint::Length(20),
            Constraint::Length(12),
            Constraint::Length(22),
            Constraint::Length(10),
            Constraint::Length(6),
        ];

        let mut table_state = TableState::default();
        if !clients.is_empty() {
            table_state.select(Some(self.selected_client));
        }

        let table = Table::new(rows, widths)
            .header(header)
            .block(
                Block::default()
                    .borders(Borders::ALL)
                    .title(format!(" Client Sessions ({}) ", clients.len())),
            )
            .row_highlight_style(
                Style::default()
                    .bg(Color::DarkGray)
                    .add_modifier(Modifier::BOLD),
            );
        frame.render_stateful_widget(table, chunks[0], &mut table_state);

        let detail = if let Some(c) = selected {
            let mut lines = vec![Line::from(vec![
                Span::styled("Subscriptions for ", Style::default().fg(Color::Gray)),
                Span::styled(
                    &c.client_id,
                    Style::default()
                        .fg(Color::Cyan)
                        .add_modifier(Modifier::BOLD),
                ),
                Span::raw(":"),
            ])];
            if c.subscriptions.is_empty() {
                lines.push(Line::from(Span::styled(
                    "  (no active subscriptions)",
                    Style::default().fg(Color::DarkGray),
                )));
            } else {
                for (filter, qos) in &c.subscriptions {
                    lines.push(Line::from(format!("  • {filter}  (QoS {})", qos.as_u8())));
                }
            }
            Paragraph::new(lines).wrap(Wrap { trim: false }).block(
                Block::default()
                    .borders(Borders::ALL)
                    .title(" Session Subscriptions "),
            )
        } else {
            Paragraph::new("No active or persisted client sessions.")
                .style(Style::default().fg(Color::DarkGray))
                .block(
                    Block::default()
                        .borders(Borders::ALL)
                        .title(" Session Subscriptions "),
                )
        };
        frame.render_widget(detail, chunks[1]);
    }

    fn render_topics_tab(&mut self, frame: &mut Frame<'_>, area: Rect) {
        let chunks = Layout::default()
            .direction(Direction::Horizontal)
            .constraints([Constraint::Percentage(55), Constraint::Percentage(45)])
            .split(area);

        let mut flat_rows = Vec::new();
        self.topic_root.flatten("", 0, &mut flat_rows);
        if !flat_rows.is_empty() && self.selected_topic >= flat_rows.len() {
            self.selected_topic = flat_rows.len() - 1;
        }

        let header = Row::new(["Topic Hierarchy", "Msgs", "Flags"]).style(
            Style::default()
                .fg(Color::Yellow)
                .add_modifier(Modifier::BOLD),
        );

        let rows: Vec<Row<'_>> = flat_rows
            .iter()
            .map(|r| {
                let indent = "  ".repeat(r.depth);
                let prefix = if r.depth == 0 { "" } else { "├─ " };
                let flag = if r.retained {
                    Cell::from("RETAINED").style(Style::default().fg(Color::Magenta))
                } else {
                    Cell::from("")
                };
                Row::new([
                    Cell::from(format!("{indent}{prefix}{}", r.segment)),
                    Cell::from(r.message_count.to_string()),
                    flag,
                ])
            })
            .collect();

        let widths = [
            Constraint::Min(24),
            Constraint::Length(8),
            Constraint::Length(10),
        ];

        let mut table_state = TableState::default();
        if !flat_rows.is_empty() {
            table_state.select(Some(self.selected_topic));
        }

        let table = Table::new(rows, widths)
            .header(header)
            .block(
                Block::default()
                    .borders(Borders::ALL)
                    .title(format!(" Topic Tree ({} nodes) ", flat_rows.len())),
            )
            .row_highlight_style(
                Style::default()
                    .bg(Color::DarkGray)
                    .add_modifier(Modifier::BOLD),
            );
        frame.render_stateful_widget(table, chunks[0], &mut table_state);

        let preview = if let Some(sel) = flat_rows.get(self.selected_topic) {
            let mut lines = vec![
                Line::from(vec![
                    Span::styled("Topic: ", Style::default().fg(Color::Gray)),
                    Span::styled(
                        sel.full_topic.clone(),
                        Style::default()
                            .fg(Color::Cyan)
                            .add_modifier(Modifier::BOLD),
                    ),
                ]),
                Line::from(format!(
                    "Messages: {}   Retained: {}   Last QoS: {}",
                    sel.message_count,
                    sel.retained,
                    sel.last_qos
                        .map_or_else(|| "-".to_owned(), |q| q.as_u8().to_string())
                )),
                Line::from("────────────────────────────────────────"),
            ];
            if let Some(payload) = sel.last_payload {
                let (kind, body) = format_payload(payload, self.force_hex);
                lines.push(Line::from(Span::styled(
                    format!("Latest Payload [{kind}] ({} bytes):", payload.len()),
                    Style::default().fg(Color::Green),
                )));
                for l in body.lines() {
                    lines.push(Line::from(l.to_owned()));
                }
            } else {
                lines.push(Line::from(Span::styled(
                    "(branch node — no direct publish on this exact level)",
                    Style::default().fg(Color::DarkGray),
                )));
            }
            Paragraph::new(lines).wrap(Wrap { trim: false }).block(
                Block::default()
                    .borders(Borders::ALL)
                    .title(" Topic Detail "),
            )
        } else {
            Paragraph::new("No topics observed yet.")
                .style(Style::default().fg(Color::DarkGray))
                .block(
                    Block::default()
                        .borders(Borders::ALL)
                        .title(" Topic Detail "),
                )
        };
        frame.render_widget(preview, chunks[1]);
    }

    fn render_footer(&self, frame: &mut Frame<'_>, area: Rect) {
        let hex_label = if self.force_hex { "Auto" } else { "Hex" };
        let pause_label = if self.paused { "Resume" } else { "Pause" };
        let sys_label = if self.hide_sys { "+$SYS" } else { "-$SYS" };
        let footer = Paragraph::new(Line::from(vec![
            Span::styled(" [1-3/Tab] ", Style::default().fg(Color::Cyan)),
            Span::raw("View  "),
            Span::styled("[↑↓/jk] ", Style::default().fg(Color::Cyan)),
            Span::raw("Nav  "),
            Span::styled("[/] ", Style::default().fg(Color::Cyan)),
            Span::raw("Filter  "),
            Span::styled("[Space] ", Style::default().fg(Color::Cyan)),
            Span::raw(format!("{pause_label}  ")),
            Span::styled("[x] ", Style::default().fg(Color::Cyan)),
            Span::raw(format!("{hex_label}  ")),
            Span::styled("[s] ", Style::default().fg(Color::Cyan)),
            Span::raw(format!("{sys_label}  ")),
            Span::styled("[c] ", Style::default().fg(Color::Cyan)),
            Span::raw("Clear  "),
            Span::styled("[?] ", Style::default().fg(Color::Yellow)),
            Span::raw("Help  "),
            Span::styled("[q] ", Style::default().fg(Color::Red)),
            Span::raw("Quit"),
        ]))
        .style(Style::default().bg(Color::Black).fg(Color::White));
        frame.render_widget(footer, area);
    }
}

fn render_help_modal(frame: &mut Frame<'_>, area: Rect) {
    let width = 56u16.min(area.width.saturating_sub(4));
    let height = 14u16.min(area.height.saturating_sub(2));
    let popup = Rect::new(
        area.x + (area.width.saturating_sub(width)) / 2,
        area.y + (area.height.saturating_sub(height)) / 2,
        width,
        height,
    );
    frame.render_widget(Clear, popup);
    let help = Paragraph::new(vec![
        Line::from("  1 / 2 / 3 or Tab   Switch Messages / Clients / Topics"),
        Line::from("  ↑ / ↓ or k / j     Move selection up / down"),
        Line::from("  g / G              Jump to top / bottom"),
        Line::from("  /                  Filter messages by topic or client"),
        Line::from("  Esc                Clear active filter or close help"),
        Line::from("  Space              Pause / resume live capture"),
        Line::from("  x                  Toggle Auto (JSON/UTF-8) vs Hexdump"),
        Line::from("  s                  Toggle hiding $SYS/ system topics"),
        Line::from("  c                  Clear message buffer"),
        Line::from("  ?                  Toggle this help overlay"),
        Line::from("  q / Ctrl-C         Exit TUI and stop broker"),
    ])
    .block(
        Block::default()
            .borders(Borders::ALL)
            .border_style(Style::default().fg(Color::Yellow))
            .title(" Keyboard Shortcuts (Esc or ? to close) "),
    );
    frame.render_widget(help, popup);
}

/// Formats a payload for preview as pretty-printed JSON, UTF-8 text, or classic hexdump.
#[must_use]
pub fn format_payload(bytes: &[u8], force_hex: bool) -> (&'static str, String) {
    if bytes.is_empty() {
        return ("EMPTY", "(empty payload)".to_owned());
    }
    if force_hex {
        return ("HEX", render_hexdump(bytes));
    }
    if let Ok(text) = std::str::from_utf8(bytes) {
        let trimmed = text.trim();
        if (trimmed.starts_with('{') || trimmed.starts_with('['))
            && let Ok(val) = serde_json::from_str::<serde_json::Value>(trimmed)
            && let Ok(pretty) = serde_json::to_string_pretty(&val)
        {
            return ("JSON", pretty);
        }
        let printable = text
            .chars()
            .all(|c| !c.is_control() || matches!(c, '\n' | '\r' | '\t'));
        if printable {
            return ("UTF-8", text.to_owned());
        }
    }
    ("HEX", render_hexdump(bytes))
}

fn render_hexdump(bytes: &[u8]) -> String {
    let mut out = String::new();
    for (row_idx, chunk) in bytes.chunks(16).enumerate() {
        let offset = row_idx * 16;
        let _ = write!(out, "{offset:04x}  ");
        for i in 0..16 {
            if let Some(&b) = chunk.get(i) {
                let _ = write!(out, "{b:02x} ");
            } else {
                out.push_str("   ");
            }
            if i == 7 {
                out.push(' ');
            }
        }
        out.push_str(" |");
        for &b in chunk {
            let ch = if b.is_ascii_graphic() || b == b' ' {
                b as char
            } else {
                '.'
            };
            out.push(ch);
        }
        out.push_str("|\n");
    }
    out
}

fn format_duration(d: Duration) -> String {
    let secs = d.as_secs();
    let h = secs / 3600;
    let m = (secs % 3600) / 60;
    let s = secs % 60;
    format!("{h:02}:{m:02}:{s:02}")
}

fn format_bytes(bytes: u64) -> String {
    const KB: f64 = 1024.0;
    const MB: f64 = KB * 1024.0;
    const GB: f64 = MB * 1024.0;
    let b = bytes as f64;
    if b >= GB {
        format!("{:.2} GiB", b / GB)
    } else if b >= MB {
        format!("{:.2} MiB", b / MB)
    } else if b >= KB {
        format!("{:.1} KiB", b / KB)
    } else {
        format!("{bytes} B")
    }
}

/// RAII guard that guarantees terminal raw mode and alternate screen are always restored.
struct TerminalGuard {
    terminal: Terminal<CrosstermBackend<Stdout>>,
}

impl TerminalGuard {
    fn enter() -> Result<Self> {
        enable_raw_mode()?;
        let mut stdout = io::stdout();
        execute!(stdout, EnterAlternateScreen)?;
        let backend = CrosstermBackend::new(stdout);
        let terminal = Terminal::new(backend)?;
        Ok(Self { terminal })
    }
}

impl Drop for TerminalGuard {
    fn drop(&mut self) {
        let _ = disable_raw_mode();
        let _ = execute!(self.terminal.backend_mut(), LeaveAlternateScreen);
        let _ = self.terminal.show_cursor();
    }
}

fn restore_terminal_on_panic() {
    let _ = disable_raw_mode();
    let _ = execute!(io::stdout(), LeaveAlternateScreen);
}

/// Runs the interactive TUI loop until the user quits (`q` / `Ctrl-C`).
///
/// Consumes `EventBus` non-blockingly so the core MQTT Router is never slowed down.
pub async fn run_tui(
    listen_addr: SocketAddr,
    ws_addr: Option<SocketAddr>,
    tls: bool,
    event_bus: EventBus,
) -> Result<()> {
    let mut rx = event_bus.subscribe();

    // Install a panic hook that restores terminal state before printing the panic message.
    let prev_hook = std::panic::take_hook();
    std::panic::set_hook(Box::new(move |info| {
        restore_terminal_on_panic();
        prev_hook(info);
    }));

    tokio::task::spawn_blocking(move || -> Result<()> {
        let mut guard = TerminalGuard::enter()?;
        let mut state = TuiState::new(listen_addr, ws_addr, tls);

        loop {
            // Drain all pending broker events without blocking.
            loop {
                match rx.try_recv() {
                    Ok(ev) => state.apply_event(ev),
                    Err(broadcast::error::TryRecvError::Lagged(n)) => {
                        state.lagged_events += n;
                    }
                    Err(
                        broadcast::error::TryRecvError::Empty
                        | broadcast::error::TryRecvError::Closed,
                    ) => break,
                }
            }

            guard.terminal.draw(|frame| state.render(frame))?;

            if event::poll(Duration::from_millis(80))?
                && let Event::Key(key) = event::read()?
                && state.handle_key(key)
            {
                break;
            }
        }
        Ok(())
    })
    .await?
}

#[cfg(test)]
mod tests {
    use super::*;
    use ratatui::backend::TestBackend;
    use std::net::{IpAddr, Ipv4Addr};

    #[test]
    fn format_payload_detects_json_utf8_and_hex() {
        let (k1, v1) = format_payload(br#"{"temp":23.5,"ok":true}"#, false);
        assert_eq!(k1, "JSON");
        assert!(v1.contains('\n'));

        let (k2, v2) = format_payload(b"hello mqtt", false);
        assert_eq!(k2, "UTF-8");
        assert_eq!(v2, "hello mqtt");

        let (k3, v3) = format_payload(&[0x00, 0xff, 0x10, b'A'], false);
        assert_eq!(k3, "HEX");
        assert!(v3.contains("00 ff 10 41"));

        let (k4, _) = format_payload(b"hello", true);
        assert_eq!(k4, "HEX");
    }

    #[test]
    fn tui_state_renders_all_tabs_on_test_backend() {
        let addr = SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 1883);
        let ws = SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 8083);
        let mut state = TuiState::new(addr, Some(ws), false);

        state.apply_event(BrokerEvent::ClientConnected {
            client_id: "sensor-1".into(),
            peer_addr: addr,
            protocol_version: ProtocolVersion::V50,
            clean_session: true,
            session_present: false,
            keep_alive: 30,
        });
        state.apply_event(BrokerEvent::ClientSubscribed {
            client_id: "sensor-1".into(),
            filters: vec![("sensors/+/temp".into(), QoS::AtLeastOnce)],
        });
        state.apply_event(BrokerEvent::MessagePublished {
            client_id: "sensor-1".into(),
            topic: "sensors/room1/temp".into(),
            qos: QoS::AtLeastOnce,
            retain: true,
            payload: Bytes::from_static(br#"{"value":24.2}"#),
            properties: Box::new(Properties {
                content_type: Some("application/json".into()),
                message_expiry_interval: Some(60),
                user_properties: vec![("unit".into(), "C".into())],
                ..Properties::default()
            }),
            matched_subscribers: 1,
        });

        let backend = TestBackend::new(120, 36);
        let mut terminal = Terminal::new(backend).unwrap();

        for tab in [TuiTab::Messages, TuiTab::Clients, TuiTab::Topics] {
            state.active_tab = tab;
            terminal.draw(|f| state.render(f)).unwrap();
        }

        // Toggle help overlay and render it.
        assert!(!state.handle_key(KeyEvent::new(KeyCode::Char('?'), KeyModifiers::NONE)));
        assert!(state.show_help);
        terminal.draw(|f| state.render(f)).unwrap();
        assert!(!state.handle_key(KeyEvent::new(KeyCode::Esc, KeyModifiers::NONE)));
        assert!(!state.show_help);

        // Toggle $SYS hiding.
        assert!(!state.handle_key(KeyEvent::new(KeyCode::Char('s'), KeyModifiers::NONE)));
        assert!(state.hide_sys);

        // Verify filter, pause, hex toggle, clear, and quit key bindings.
        assert!(!state.handle_key(KeyEvent::new(KeyCode::Char('/'), KeyModifiers::NONE)));
        assert!(state.editing_filter);
        assert!(!state.handle_key(KeyEvent::new(KeyCode::Char('r'), KeyModifiers::NONE)));
        assert!(!state.handle_key(KeyEvent::new(KeyCode::Enter, KeyModifiers::NONE)));
        assert_eq!(state.filter_input, "r");
        assert_eq!(state.filtered_messages().len(), 1);

        assert!(!state.handle_key(KeyEvent::new(KeyCode::Char(' '), KeyModifiers::NONE)));
        assert!(state.paused);
        assert!(!state.handle_key(KeyEvent::new(KeyCode::Char('x'), KeyModifiers::NONE)));
        assert!(state.force_hex);
        assert!(!state.handle_key(KeyEvent::new(KeyCode::Char('c'), KeyModifiers::NONE)));
        assert!(state.messages.is_empty());
        assert!(state.handle_key(KeyEvent::new(KeyCode::Char('q'), KeyModifiers::NONE)));
    }
}
