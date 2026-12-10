// Copyright 2025 c-fraser
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

#[cfg(target_os = "linux")]
use arboard::SetExtLinux;
use async_trait::async_trait;
use clap::{Parser, ValueEnum};
use crossterm::event::{self, Event, KeyCode, KeyEventKind};
use crossterm::terminal::{
    EnterAlternateScreen, LeaveAlternateScreen, disable_raw_mode, enable_raw_mode,
};
use neodiff::{
    Diff, DiffConfig, DiffSummary, DiffWriter, EntityCount, EntityKind, GraphConfig, GraphDiffer,
    NodeRef, PropertyDiff, diff_graphs, new_jsonl_writer,
};
use ratatui::Terminal;
use ratatui::backend::CrosstermBackend;
use ratatui::layout::{Constraint, Direction, Layout};
use ratatui::style::{Color, Modifier, Style};
use ratatui::text::{Line, Span};
use ratatui::widgets::{Block, Borders, Paragraph};
use serde_json::Value;
use similar::{ChangeTag, TextDiff};
use std::collections::{BTreeMap, HashMap, HashSet, VecDeque};
use std::error::Error;
use std::fs::File;
use std::io::{self, IsTerminal};
use std::process;
use std::sync::{Arc, Mutex as StdMutex};
use tokio::sync::mpsc;
use tracing_subscriber::layer::SubscriberExt;
use tracing_subscriber::registry::Registry;
use tui_tree_widget::{Tree, TreeItem, TreeState};
use url::Url;

#[tokio::main]
async fn main() -> Result<(), Box<dyn Error + Send + Sync>> {
    let args = Args::parse();

    let source = parse_neo4j_uri(&args.source)?;
    let target = parse_neo4j_uri(&args.target)?;
    let include_diff_tags = args
        .diffs
        .map(|tags| tags.into_iter().collect::<HashSet<_>>());
    let diff_config = DiffConfig::new(
        args.nodes.unwrap_or_default(),
        args.exclude_nodes.unwrap_or_default(),
        args.relationships.unwrap_or_default(),
        args.exclude_relationships.unwrap_or_default(),
        args.exclude_property_keys.unwrap_or_default(),
        args.max_diffs,
        include_diff_tags,
        Some(args.similarity_threshold),
    )?;

    // use TUI if explicitly requested or if stdout is a TTY
    let use_tui = args.output.is_none()
        && args
            .format
            .as_ref()
            .map(|f| matches!(f, OutputFormat::Tui))
            .unwrap_or_else(|| io::stdout().is_terminal());

    let timeout = args.timeout.map(std::time::Duration::from_secs);

    if use_tui {
        let (sender, receiver) = mpsc::unbounded_channel();
        let (request_sender, request_receiver) = mpsc::unbounded_channel();
        let layer = TuiTracingLayer {
            sender: sender.clone(),
        };
        let subscriber = Registry::default().with(layer);
        let _ = tracing::subscriber::set_global_default(subscriber);
        let mut writer = TuiWriter::with_channel(sender, receiver, request_sender);
        let result = run_interactive(
            &source,
            &target,
            &diff_config,
            &mut writer,
            request_receiver,
            timeout,
        )
        .await;
        if let Err(e) = &result {
            writer.send_error(&e.to_string());
        }
        writer.summarize().await?;
        if result.is_err() {
            process::exit(1);
        }
        Ok(())
    } else {
        let mut writer: Box<dyn DiffWriter> = match &args.output {
            Some(path) => new_jsonl_writer(File::create(path)?),
            None => new_jsonl_writer(io::stdout()),
        };
        run_diff(&source, &target, &diff_config, writer.as_mut(), timeout).await
    }
}

#[derive(Parser)]
#[command(name = "neodiff", about = "Neo4j graph comparison tool", version)]
struct Args {
    /// *Source* graph URI: bolt://[user]:[password]@[host]:[port]/[database]
    #[arg(long)]
    source: String,

    /// *Target* graph URI: bolt://[user]:[password]@[host]:[port]/[database]
    #[arg(long)]
    target: String,

    /// Output file (implies --format=jsonl)
    #[arg(short, long)]
    output: Option<String>,

    /// Output format (default: tui if stdout is a TTY, otherwise jsonl)
    #[arg(long, value_enum)]
    format: Option<OutputFormat>,

    /// Only compare nodes with labels matching these regex patterns (comma-separated)
    #[arg(long, value_delimiter = ',')]
    nodes: Option<Vec<String>>,

    /// Exclude nodes with labels matching these regex patterns (comma-separated)
    #[arg(long, value_delimiter = ',')]
    exclude_nodes: Option<Vec<String>>,

    /// Only compare relationships with types matching these regex patterns (comma-separated)
    #[arg(long, value_delimiter = ',')]
    relationships: Option<Vec<String>>,

    /// Exclude relationships with types matching these regex patterns (comma-separated)
    #[arg(long, value_delimiter = ',')]
    exclude_relationships: Option<Vec<String>>,

    /// Exclude properties with keys matching these regex patterns (comma-separated)
    #[arg(long, value_delimiter = ',')]
    exclude_property_keys: Option<Vec<String>>,

    /// Maximum number of differences to report per node label or relationship type
    #[arg(long, value_parser = clap::builder::RangedU64ValueParser::<usize>::new().range(1..))]
    max_diffs: Option<usize>,

    /// Only write differences of these types (comma-separated). Options: SourceNodeLabel,
    /// TargetNodeLabel, SourceRelationshipType, TargetRelationshipType, SourceNode,
    /// TargetNode, ModifiedNode, SourceRelationship, TargetRelationship, ModifiedRelationship
    #[arg(long, value_delimiter = ',')]
    diffs: Option<Vec<String>>,

    /// Similarity threshold (0-100) for fuzzy matching nodes/relationships without unique
    /// constraints. Entities with property similarity at or above this threshold are reported
    /// as modified rather than separate removed/added diffs. Set to 0 to disable.
    #[arg(
        long,
        value_parser = clap::builder::RangedU64ValueParser::<u8>::new().range(0..=100),
        default_value_t = neodiff::DiffConfig::DEFAULT_SIMILARITY_THRESHOLD
    )]
    similarity_threshold: u8,

    /// Maximum seconds to wait for the diff operation before failing. Useful when the Neo4j
    /// server is slow to respond or the connection is unreliable. In the TUI, the limit applies
    /// to each step (counting, and comparing each label or type). No limit by default.
    #[arg(long, value_parser = clap::builder::RangedU64ValueParser::<u64>::new().range(1..))]
    timeout: Option<u64>,
}

#[derive(Debug, Clone, ValueEnum)]
enum OutputFormat {
    /// Interactive TUI
    Tui,
    /// JSON Lines format
    Jsonl,
}

async fn run_diff(
    source: &GraphConfig,
    target: &GraphConfig,
    config: &DiffConfig,
    writer: &mut dyn DiffWriter,
    timeout: Option<std::time::Duration>,
) -> Result<(), Box<dyn Error + Send + Sync>> {
    with_timeout(diff_graphs(source, target, config, writer), timeout).await
}

async fn with_timeout<T>(
    fut: impl Future<Output = Result<T, Box<dyn Error + Send + Sync>>>,
    timeout: Option<std::time::Duration>,
) -> Result<T, Box<dyn Error + Send + Sync>> {
    match timeout {
        Some(duration) => tokio::time::timeout(duration, fut)
            .await
            .unwrap_or_else(|_| Err(format!("timed out after {}s", duration.as_secs()).into())),
        None => fut.await,
    }
}

// compares the node and relationship counts, then compares each node label or relationship
// type requested by the TUI until it exits
async fn run_interactive(
    source: &GraphConfig,
    target: &GraphConfig,
    config: &DiffConfig,
    writer: &mut TuiWriter,
    requests: mpsc::UnboundedReceiver<EntityKey>,
    timeout: Option<std::time::Duration>,
) -> Result<(), Box<dyn Error + Send + Sync>> {
    let tui = writer.sender.clone();
    tokio::select! {
        result = serve_requests(source, target, config, writer, requests, timeout) => result,
        // abandon any in-flight comparison once the TUI exits
        _ = tui.closed() => Ok(()),
    }
}

async fn serve_requests(
    source: &GraphConfig,
    target: &GraphConfig,
    config: &DiffConfig,
    writer: &mut TuiWriter,
    mut requests: mpsc::UnboundedReceiver<EntityKey>,
    timeout: Option<std::time::Duration>,
) -> Result<(), Box<dyn Error + Send + Sync>> {
    let differ = with_timeout(GraphDiffer::connect(source, target, config), timeout).await?;
    with_timeout(differ.diff_schema(writer), timeout).await?;
    let counts = with_timeout(differ.counts(), timeout).await?;
    writer.send(TuiMessage::Counts(counts));
    while let Some((kind, name)) = requests.recv().await {
        writer.send(TuiMessage::Entity(
            (kind, name.clone()),
            EntityState::Running,
        ));
        let diff = async {
            match kind {
                EntityKind::Node => differ.diff_nodes(&name, writer).await,
                EntityKind::Relationship => differ.diff_relationships(&name, writer).await,
            }
        };
        let state = match with_timeout(diff, timeout).await {
            Ok(()) => EntityState::Done,
            Err(e) => {
                tracing::error!("Failed to compare {}: {}", entity_display(kind, &name), e);
                EntityState::Failed
            }
        };
        writer.send(TuiMessage::Entity((kind, name), state));
    }
    Ok(())
}

fn parse_neo4j_uri(uri_str: &str) -> Result<GraphConfig, Box<dyn Error + Send + Sync>> {
    let parsed = Url::parse(uri_str)?;

    let scheme = parsed.scheme();
    if scheme != "bolt" && scheme != "neo4j" && scheme != "bolt+s" && scheme != "neo4j+s" {
        return Err(format!(
            "Unsupported scheme '{}', expected bolt, bolt+s, neo4j, or neo4j+s",
            scheme
        )
        .into());
    }

    let decode = |s: &str| -> Result<String, Box<dyn Error + Send + Sync>> {
        Ok(percent_encoding::percent_decode_str(s)
            .decode_utf8()?
            .to_string())
    };

    let user = if parsed.username().is_empty() {
        "neo4j".to_string()
    } else {
        decode(parsed.username())?
    };
    let password = parsed
        .password()
        .map(decode)
        .transpose()?
        .ok_or("Password is required; e.g., bolt://neo4j:password@host:7687")?;
    let host = parsed.host_str().ok_or("Host is required")?;
    let port = parsed.port().unwrap_or(7687);

    // database name from path (e.g., bolt://host:7687/mydb)
    let database = {
        let path = parsed.path();
        if path.is_empty() || path == "/" {
            None
        } else {
            Some(path.trim_start_matches('/').to_string())
        }
    };

    let uri = format!("{}://{}:{}", scheme, host, port);
    Ok(GraphConfig::new(uri, user, password, database.as_deref()))
}

struct TuiWriter {
    state: Arc<StdMutex<TuiState>>,
    sender: mpsc::UnboundedSender<TuiMessage>,
    handle: Option<std::thread::JoinHandle<Result<(), Box<dyn Error + Send + Sync>>>>,
}

// a node label or relationship type
type EntityKey = (EntityKind, String);

fn entity_display(kind: EntityKind, name: &str) -> String {
    match kind {
        EntityKind::Node => format!(":{}", name),
        EntityKind::Relationship => format!("[:{}]", name),
    }
}

// drill-down state of a node label or relationship type; absent until requested
#[derive(Clone, Copy, PartialEq, Eq)]
enum EntityState {
    Queued,
    Running,
    Done,
    Failed,
}

#[derive(Default)]
struct DiffIndex {
    next_seq: u64,
    schema_seqs: Vec<u64>,
    entities: HashMap<EntityKey, EntityDiffs>,
}

// sequences and running counts of the diffs of a node label or relationship type
#[derive(Default)]
struct EntityDiffs {
    seqs: Vec<u64>,
    counts: DiffCounts,
}

struct TuiState {
    // temporary on-disk KV store; deleted when dropped
    db: sled::Db,
    // lightweight index for tree navigation without loading all diffs
    index: DiffIndex,
    summary: DiffSummary,
    // node and relationship counts of both graphs; `None` until counted
    counts: Option<Vec<EntityCount>>,
    entity_states: HashMap<EntityKey, EntityState>,
    error: Option<String>,
    // incremented when diffs change; used to avoid rebuilding tree items every frame
    generation: u64,
    // brief status message (e.g., "Copied!") with expiration time
    status_message: Option<(String, std::time::Instant)>,
    // ring buffer of recent log lines from tracing events
    log_lines: VecDeque<(String, tracing::Level)>,
}

const LOG_CAPACITY: usize = 50;
// maximum diffs rendered per node label or relationship type; excess shown as "... N more"
const TREE_PAGE_SIZE: usize = 200;

impl TuiState {
    fn new() -> Self {
        let db_path = std::env::temp_dir().join(format!("neodiff-{}", process::id()));
        let db = sled::Config::new()
            .path(&db_path)
            .temporary(true)
            .open()
            .expect("failed to open temporary sled database");
        Self {
            db,
            index: DiffIndex::default(),
            summary: DiffSummary::default(),
            counts: None,
            entity_states: HashMap::new(),
            error: None,
            generation: 0,
            status_message: None,
            log_lines: VecDeque::with_capacity(LOG_CAPACITY),
        }
    }

    fn store_diff(&mut self, diff: Diff) {
        let seq = self.index.next_seq;
        self.index.next_seq += 1;
        let key = seq.to_be_bytes();
        if let Ok(value) = serde_json::to_vec(&diff) {
            let _ = self.db.insert(key, value);
        }
        self.index.update_with_diff(&diff, seq);
    }

    // discards the diffs streamed by an earlier, failed comparison of the entity, so a retry
    // doesn't duplicate them
    fn discard_entity(&mut self, key: &EntityKey) {
        let Some(entity) = self.index.entities.remove(key) else {
            return;
        };
        for seq in &entity.seqs {
            let _ = self.db.remove(seq.to_be_bytes());
        }
        let counts = &entity.counts;
        let summary = &mut self.summary;
        let (added, removed, modified) = match key.0 {
            EntityKind::Node => {
                summary.nodes_by_label.remove(&key.1);
                (
                    &mut summary.nodes_added,
                    &mut summary.nodes_removed,
                    &mut summary.nodes_modified,
                )
            }
            EntityKind::Relationship => {
                summary.relationships_by_type.remove(&key.1);
                (
                    &mut summary.relationships_added,
                    &mut summary.relationships_removed,
                    &mut summary.relationships_modified,
                )
            }
        };
        *added = added.saturating_sub(counts.added as u64);
        *removed = removed.saturating_sub(counts.removed as u64);
        *modified = modified.saturating_sub(counts.modified as u64);
    }

    fn load_diff(&self, seq: u64) -> Option<Diff> {
        let key = seq.to_be_bytes();
        let ivec = self.db.get(key).ok()??;
        serde_json::from_slice(&ivec).ok()
    }

    fn set_status(&mut self, msg: &str) {
        self.status_message = Some((
            msg.to_string(),
            std::time::Instant::now() + std::time::Duration::from_secs(2),
        ));
    }

    fn active_status_msg(&self) -> Option<String> {
        self.status_message
            .as_ref()
            .and_then(|(msg, expires)| (std::time::Instant::now() < *expires).then(|| msg.clone()))
    }

    fn push_log(&mut self, line: String, level: tracing::Level) {
        if self.log_lines.len() >= LOG_CAPACITY {
            self.log_lines.pop_front();
        }
        self.log_lines.push_back((line, level));
    }
}

impl DiffIndex {
    fn update_with_diff(&mut self, diff: &Diff, seq: u64) {
        let key = match diff {
            Diff::SourceNodeLabel { .. }
            | Diff::TargetNodeLabel { .. }
            | Diff::SourceRelationshipType { .. }
            | Diff::TargetRelationshipType { .. } => {
                self.schema_seqs.push(seq);
                return;
            }
            Diff::SourceNode { label, .. }
            | Diff::TargetNode { label, .. }
            | Diff::ModifiedNode { label, .. } => (EntityKind::Node, label.clone()),
            Diff::SourceRelationship {
                relationship_type, ..
            }
            | Diff::TargetRelationship {
                relationship_type, ..
            }
            | Diff::ModifiedRelationship {
                relationship_type, ..
            } => (EntityKind::Relationship, relationship_type.clone()),
        };
        let entity = self.entities.entry(key).or_default();
        entity.seqs.push(seq);
        entity.counts.count_diff(diff);
    }
}

enum TuiMessage {
    Diff(Diff),
    Counts(Vec<EntityCount>),
    Entity(EntityKey, EntityState),
    Error(String),
    Log(String, tracing::Level),
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum DiffCategory {
    Removed,
    Added,
    Modified,
}

impl DiffCategory {
    fn from_diff(diff: &Diff) -> Option<Self> {
        match diff {
            Diff::SourceNodeLabel { .. }
            | Diff::SourceRelationshipType { .. }
            | Diff::SourceNode { .. }
            | Diff::SourceRelationship { .. } => Some(Self::Removed),
            Diff::TargetNodeLabel { .. }
            | Diff::TargetRelationshipType { .. }
            | Diff::TargetNode { .. }
            | Diff::TargetRelationship { .. } => Some(Self::Added),
            Diff::ModifiedNode { .. } | Diff::ModifiedRelationship { .. } => Some(Self::Modified),
        }
    }

    fn color(self) -> Color {
        match self {
            Self::Removed => Color::Red,
            Self::Added => Color::Green,
            Self::Modified => Color::Yellow,
        }
    }

    fn style(self) -> Style {
        Style::default().fg(self.color())
    }
}

#[derive(Default, Clone)]
struct DiffCounts {
    added: usize,
    removed: usize,
    modified: usize,
}

impl DiffCounts {
    fn total(&self) -> usize {
        self.added + self.removed + self.modified
    }

    fn count(&mut self, category: DiffCategory) {
        match category {
            DiffCategory::Removed => self.removed += 1,
            DiffCategory::Added => self.added += 1,
            DiffCategory::Modified => self.modified += 1,
        }
    }

    fn count_diff(&mut self, diff: &Diff) {
        if let Some(cat) = DiffCategory::from_diff(diff) {
            self.count(cat);
        }
    }

    fn merge(&mut self, other: &DiffCounts) {
        self.added += other.added;
        self.removed += other.removed;
        self.modified += other.modified;
    }

    // formats counts as colored spans: "-N +N ~N" (omitting zero counts)
    fn to_spans(&self) -> Vec<Span<'static>> {
        let mut spans = Vec::new();

        if self.removed > 0 {
            spans.push(Span::styled(
                format!("-{}", self.removed),
                DiffCategory::Removed.style(),
            ));
        }

        if self.added > 0 {
            if !spans.is_empty() {
                spans.push(Span::raw(" "));
            }
            spans.push(Span::styled(
                format!("+{}", self.added),
                DiffCategory::Added.style(),
            ));
        }

        if self.modified > 0 {
            if !spans.is_empty() {
                spans.push(Span::raw(" "));
            }
            spans.push(Span::styled(
                format!("~{}", self.modified),
                DiffCategory::Modified.style(),
            ));
        }

        if spans.is_empty() {
            spans.push(Span::raw("0"));
        }

        spans
    }
}

fn build_summary_line(label: &str, removed: u64, added: u64, modified: u64) -> Line<'static> {
    Line::from(vec![
        Span::raw(format!("{}: ", label)),
        Span::styled(format!("-{}", removed), DiffCategory::Removed.style()),
        Span::raw(" "),
        Span::styled(format!("+{}", added), DiffCategory::Added.style()),
        Span::raw(" "),
        Span::styled(format!("~{}", modified), DiffCategory::Modified.style()),
    ])
}

struct TuiTracingLayer {
    sender: mpsc::UnboundedSender<TuiMessage>,
}

#[derive(Default)]
struct MessageVisitor {
    message: Option<String>,
}

impl tracing::field::Visit for MessageVisitor {
    fn record_str(&mut self, field: &tracing::field::Field, value: &str) {
        if field.name() == "message" {
            self.message = Some(value.to_string());
        }
    }

    fn record_debug(&mut self, field: &tracing::field::Field, value: &dyn std::fmt::Debug) {
        if field.name() == "message" {
            self.message = Some(format!("{:?}", value));
        }
    }
}

impl<S: tracing::Subscriber> tracing_subscriber::Layer<S> for TuiTracingLayer {
    fn on_event(
        &self,
        event: &tracing::Event<'_>,
        _ctx: tracing_subscriber::layer::Context<'_, S>,
    ) {
        let mut visitor = MessageVisitor::default();
        event.record(&mut visitor);
        if let Some(message) = visitor.message {
            let level = *event.metadata().level();
            let _ = self.sender.send(TuiMessage::Log(message, level));
        }
    }
}

impl TuiWriter {
    fn with_channel(
        sender: mpsc::UnboundedSender<TuiMessage>,
        receiver: mpsc::UnboundedReceiver<TuiMessage>,
        requests: mpsc::UnboundedSender<EntityKey>,
    ) -> Self {
        let state = Arc::new(StdMutex::new(TuiState::new()));
        let tui_state = Arc::clone(&state);
        let tui_handle =
            std::thread::spawn(move || Self::run_tui_loop(tui_state, receiver, requests));
        Self {
            state,
            sender,
            handle: Some(tui_handle),
        }
    }

    fn send(&self, message: TuiMessage) {
        let _ = self.sender.send(message);
    }

    fn send_error(&self, err: &str) {
        self.send(TuiMessage::Error(err.to_string()));
    }

    async fn wait_for_exit(&mut self) -> Result<(), Box<dyn Error + Send + Sync>> {
        if let Some(handle) = self.handle.take() {
            tokio::task::spawn_blocking(move || handle.join())
                .await?
                .map_err(|_| "TUI thread panicked")??;
        }
        Ok(())
    }

    fn run_tui_loop(
        state: Arc<StdMutex<TuiState>>,
        mut receiver: mpsc::UnboundedReceiver<TuiMessage>,
        requests: mpsc::UnboundedSender<EntityKey>,
    ) -> Result<(), Box<dyn Error + Send + Sync>> {
        enable_raw_mode()?;
        let mut stdout = io::stdout();
        crossterm::execute!(stdout, EnterAlternateScreen)?;
        let backend = CrosstermBackend::new(stdout);
        let mut terminal = Terminal::new(backend)?;
        let mut tree_state = TreeState::default();
        let mut spinner_frame = 0usize;
        let spinner_chars = ['⠋', '⠙', '⠹', '⠸', '⠼', '⠴', '⠦', '⠧', '⠇', '⠏'];

        // cached tree items; rebuilt only when generation changes
        let mut cached_items: Vec<TreeItem<'static, String>> = Vec::new();
        let mut cached_generation: u64 = u64::MAX;

        loop {
            // drain all pending messages without blocking; hold a single lock for the whole batch
            {
                let mut tui_state = state.lock().map_err(|e| e.to_string())?;
                loop {
                    match receiver.try_recv() {
                        Ok(TuiMessage::Diff(diff)) => {
                            tui_state.summary.update(&diff);
                            tui_state.store_diff(diff);
                            tui_state.generation += 1;
                        }
                        Ok(TuiMessage::Counts(counts)) => {
                            tui_state.counts = Some(counts);
                            tui_state.generation += 1;
                        }
                        Ok(TuiMessage::Entity(key, entity_state)) => {
                            if entity_state == EntityState::Running {
                                tui_state.discard_entity(&key);
                            }
                            tui_state.entity_states.insert(key, entity_state);
                            tui_state.generation += 1;
                        }
                        Ok(TuiMessage::Log(line, level)) => tui_state.push_log(line, level),
                        Ok(TuiMessage::Error(err)) => tui_state.error = Some(err),
                        Err(_) => break,
                    }
                }
            }

            // extract state under lock; rebuild tree items only when generation changes
            let (summary, error, status_msg, log_lines, counted, running, queued) = {
                let tui_state = state.lock().map_err(|e| e.to_string())?;
                if tui_state.generation != cached_generation {
                    cached_items = Self::build_tree_items(&tui_state);
                    cached_generation = tui_state.generation;
                }
                let status_msg = tui_state.active_status_msg();
                let log_lines: Vec<(String, tracing::Level)> =
                    tui_state.log_lines.iter().cloned().collect();
                let states = &tui_state.entity_states;
                let running = states
                    .iter()
                    .find(|(_, state)| **state == EntityState::Running)
                    .map(|((kind, name), _)| entity_display(*kind, name));
                let queued = states
                    .values()
                    .filter(|state| **state == EntityState::Queued)
                    .count();
                (
                    tui_state.summary.clone(),
                    tui_state.error.clone(),
                    status_msg,
                    log_lines,
                    tui_state.counts.is_some(),
                    running,
                    queued,
                )
            };
            let busy = error.is_none() && (!counted || running.is_some() || queued > 0);
            let items = &cached_items;

            spinner_frame = (spinner_frame + 1) % spinner_chars.len();

            terminal.draw(|f| {
                // layout: header row (summary + legend), log panel, then diff tree
                let chunks = Layout::default()
                    .direction(Direction::Vertical)
                    .constraints([
                        Constraint::Length(5),
                        Constraint::Length(6),
                        Constraint::Min(0),
                    ])
                    .split(f.area());
                let header_chunks = Layout::default()
                    .direction(Direction::Horizontal)
                    .constraints([Constraint::Min(30), Constraint::Length(30)])
                    .split(chunks[0]);

                let status_line = if let Some(ref err) = error {
                    Line::from(Span::styled(
                        format!("Error: {}", Self::extract_error_message(err)),
                        Style::default().fg(Color::Red).bold(),
                    ))
                } else if !busy {
                    Line::from(Span::styled(
                        "Ready (expand a label or type to compare)",
                        Style::default().fg(Color::Green).bold(),
                    ))
                } else {
                    let progress_text = match (&running, queued) {
                        _ if !counted => "Counting nodes and relationships...".to_string(),
                        (Some(entity), 0) => format!("Comparing {}...", entity),
                        (Some(entity), n) => format!("Comparing {}... ({} queued)", entity, n),
                        (None, n) => format!("Comparing... ({} queued)", n),
                    };
                    Line::from(vec![
                        Span::styled(
                            format!("{} ", spinner_chars[spinner_frame]),
                            Style::default().fg(Color::Cyan),
                        ),
                        Span::styled(progress_text, Style::default().fg(Color::Cyan)),
                    ])
                };
                let summary_text = vec![
                    build_summary_line(
                        "Nodes",
                        summary.nodes_removed,
                        summary.nodes_added,
                        summary.nodes_modified,
                    ),
                    build_summary_line(
                        "Relationships",
                        summary.relationships_removed,
                        summary.relationships_added,
                        summary.relationships_modified,
                    ),
                    status_line,
                ];

                // summary panel (left)
                let summary_widget = Paragraph::new(summary_text).block(
                    Block::default()
                        .borders(Borders::ALL)
                        .title(format!(" Summary ({} differences) ", summary.total()))
                        .title_style(Style::default().bold()),
                );
                f.render_widget(summary_widget, header_chunks[0]);

                // legend panel (right)
                let legend_text = vec![
                    Line::from(vec![
                        Span::styled("- ", DiffCategory::Removed.style()),
                        Span::raw("only in source"),
                    ]),
                    Line::from(vec![
                        Span::styled("+ ", DiffCategory::Added.style()),
                        Span::raw("only in target"),
                    ]),
                    Line::from(vec![
                        Span::styled("~ ", DiffCategory::Modified.style()),
                        Span::raw("modified"),
                    ]),
                ];
                let legend_widget =
                    Paragraph::new(legend_text).block(Block::default().borders(Borders::ALL));
                f.render_widget(legend_widget, header_chunks[1]);

                // log panel
                // subtract 2 for top and bottom borders
                let log_panel_height = chunks[1].height.saturating_sub(2) as usize;
                let visible_logs: Vec<Line> = log_lines
                    .iter()
                    .rev()
                    .take(log_panel_height)
                    .rev()
                    .map(|(msg, level)| {
                        let color = match *level {
                            tracing::Level::ERROR => Color::Red,
                            tracing::Level::WARN => Color::Yellow,
                            tracing::Level::INFO => Color::Cyan,
                            tracing::Level::DEBUG => Color::DarkGray,
                            tracing::Level::TRACE => Color::DarkGray,
                        };
                        let prefix = match *level {
                            tracing::Level::ERROR => "ERROR",
                            tracing::Level::WARN => " WARN",
                            tracing::Level::INFO => " INFO",
                            tracing::Level::DEBUG => "DEBUG",
                            tracing::Level::TRACE => "TRACE",
                        };
                        Line::from(Span::styled(
                            format!("{} {}", prefix, msg),
                            Style::default().fg(color),
                        ))
                    })
                    .collect();
                let log_widget = Paragraph::new(visible_logs).block(
                    Block::default()
                        .borders(Borders::ALL)
                        .title(" Log ")
                        .title_style(Style::default().bold()),
                );
                f.render_widget(log_widget, chunks[1]);

                // diff tree (main content area)
                let keys = "↑↓ ←→ navigate, →: compare, c: copy, q: quit";
                let tree_title = if let Some(msg) = &status_msg {
                    format!(" Differences - {} ({}) ", msg, keys)
                } else {
                    format!(" Differences ({}) ", keys)
                };
                if items.is_empty() {
                    let message = if error.is_some() {
                        "Comparison failed."
                    } else if !counted {
                        "Counting nodes and relationships..."
                    } else {
                        "No node labels or relationship types to compare."
                    };
                    let empty_message = Paragraph::new(message)
                        .block(
                            Block::default()
                                .borders(Borders::ALL)
                                .title(tree_title)
                                .title_style(Style::default().bold()),
                        )
                        .style(Style::default().fg(Color::DarkGray));
                    f.render_widget(empty_message, chunks[2]);
                } else if let Ok(tree) = Tree::new(items) {
                    let tree = tree
                        .block(
                            Block::default()
                                .borders(Borders::ALL)
                                .title(tree_title)
                                .title_style(Style::default().bold()),
                        )
                        .highlight_style(
                            Style::default()
                                .add_modifier(Modifier::BOLD)
                                .bg(Color::DarkGray),
                        );
                    f.render_stateful_widget(tree, chunks[2], &mut tree_state);
                }
            })?;

            // poll with short timeout during comparison (spinner), longer when idle
            let poll_timeout = if busy {
                std::time::Duration::from_millis(50)
            } else {
                std::time::Duration::from_millis(100)
            };
            if event::poll(poll_timeout)?
                && let Event::Key(key) = event::read()?
                && key.kind == KeyEventKind::Press
            {
                match key.code {
                    KeyCode::Char('q') | KeyCode::Esc => break,
                    KeyCode::Down | KeyCode::Char('j') => {
                        tree_state.key_down();
                    }
                    KeyCode::Up | KeyCode::Char('k') => {
                        tree_state.key_up();
                    }
                    KeyCode::Left | KeyCode::Char('h') => {
                        tree_state.key_left();
                    }
                    KeyCode::Right | KeyCode::Char('l') | KeyCode::Enter => {
                        // expanding a label or type compares it, or retries a failed comparison
                        if let Some(key) = Self::entity_for_selection(tree_state.selected()) {
                            let mut tui_state = state.lock().map_err(|e| e.to_string())?;
                            if matches!(
                                tui_state.entity_states.get(&key),
                                None | Some(EntityState::Failed)
                            ) {
                                tui_state
                                    .entity_states
                                    .insert(key.clone(), EntityState::Queued);
                                tui_state.generation += 1;
                                let _ = requests.send(key);
                            }
                        }
                        tree_state.key_right();
                    }
                    KeyCode::Home => {
                        tree_state.select_first();
                    }
                    KeyCode::End => {
                        tree_state.select_last();
                    }
                    KeyCode::Char('c') => {
                        // copy MATCH query for selected diff to clipboard
                        let selected_path = tree_state.selected();
                        if !selected_path.is_empty() {
                            let mut tui_state = state.lock().map_err(|e| e.to_string())?;
                            if let Some(diff) =
                                Self::find_diff_by_tree_path(&tui_state, selected_path)
                            {
                                if let Some(query) = Self::generate_match_query(&diff) {
                                    match arboard::Clipboard::new() {
                                        Ok(mut clipboard) => {
                                            // on Linux, use wait() to fork a background process
                                            // that serves the clipboard data until another app
                                            // claims it
                                            #[cfg(target_os = "linux")]
                                            let result = clipboard.set().wait().text(query);
                                            #[cfg(not(target_os = "linux"))]
                                            let result = clipboard.set_text(&query);

                                            tui_state.set_status(if result.is_ok() {
                                                "Copied!"
                                            } else {
                                                "Copy failed"
                                            });
                                        }
                                        Err(_) => {
                                            tui_state.set_status("Clipboard unavailable");
                                        }
                                    }
                                } else {
                                    tui_state.set_status("No element ID");
                                }
                            }
                        }
                    }
                    _ => {}
                }
            }
        }

        disable_raw_mode()?;
        crossterm::execute!(terminal.backend_mut(), LeaveAlternateScreen)?;
        Ok(())
    }

    // builds the hierarchical tree of diffs for the TUI widget
    // node labels and relationship types are listed with their counts, ordered by the largest
    // count difference; their diffs are loaded lazily from sled once compared, and only the
    // first TREE_PAGE_SIZE diffs per label or type are rendered, so the tree size stays bounded
    // regardless of graph scale
    fn build_tree_items(state: &TuiState) -> Vec<TreeItem<'static, String>> {
        let index = &state.index;
        let mut items = Vec::new();

        if !index.schema_seqs.is_empty() {
            let schema_children: Vec<_> = index
                .schema_seqs
                .iter()
                .filter_map(|&seq| {
                    let diff = state.load_diff(seq)?;
                    let item_id = format!("schema_{}", seq);
                    let (text, _) = Self::format_diff(&diff, &item_id);
                    let style =
                        DiffCategory::from_diff(&diff).map_or(Style::default(), |c| c.style());
                    Some(TreeItem::new_leaf(item_id, Self::styled_line(&text, style)))
                })
                .collect();
            if let Ok(item) = TreeItem::new(
                "schema".to_string(),
                format!("Schema ({})", index.schema_seqs.len()),
                schema_children,
            ) {
                items.push(item);
            }
        }

        let Some(counts) = &state.counts else {
            return items;
        };
        for (kind, id, title) in [
            (EntityKind::Node, "nodes", "Nodes"),
            (EntityKind::Relationship, "relationships", "Relationships"),
        ] {
            let mut rows: Vec<_> = counts.iter().filter(|c| c.kind == kind).collect();
            if rows.is_empty() {
                continue;
            }
            rows.sort_by(|a, b| {
                (b.delta().unsigned_abs().cmp(&a.delta().unsigned_abs()))
                    .then_with(|| a.name.cmp(&b.name))
            });
            let mut diff_counts = DiffCounts::default();
            for row in &rows {
                if let Some(entity) = index.entities.get(&(kind, row.name.clone())) {
                    diff_counts.merge(&entity.counts);
                }
            }
            let differing = rows.iter().filter(|c| c.differs()).count();
            let mut header = vec![Span::styled(
                format!("{} ({} of {} counts differ", title, differing, rows.len()),
                Style::default().add_modifier(Modifier::BOLD),
            )];
            if diff_counts.total() > 0 {
                header.push(Span::raw(" | "));
                header.extend(diff_counts.to_spans());
            }
            header.push(Span::raw(")"));
            let children = rows
                .iter()
                .map(|row| Self::build_entity_item(state, row))
                .collect();
            if let Ok(item) = TreeItem::new(id.to_string(), Line::from(header), children) {
                items.push(item);
            }
        }

        items
    }

    // builds a node label or relationship type item: its counts, then its diffs once compared
    fn build_entity_item(state: &TuiState, count: &EntityCount) -> TreeItem<'static, String> {
        let key = (count.kind, count.name.clone());
        let item_id = match count.kind {
            EntityKind::Node => format!("label_{}", count.name),
            EntityKind::Relationship => format!("type_{}", count.name),
        };
        let entity = state.index.entities.get(&key);
        let entity_state = state.entity_states.get(&key).copied();

        let mut header = vec![
            Span::styled(
                entity_display(count.kind, &count.name),
                Style::default().add_modifier(Modifier::BOLD),
            ),
            Span::raw(format!(" {} → {} ", count.source, count.target)),
        ];
        header.push(match count.delta() {
            0 => Span::styled("(=)", Style::default().fg(Color::DarkGray)),
            delta if delta > 0 => {
                Span::styled(format!("({:+})", delta), DiffCategory::Added.style())
            }
            delta => Span::styled(format!("({})", delta), DiffCategory::Removed.style()),
        });
        if let Some(entity) = entity {
            header.push(Span::raw(" | "));
            header.extend(entity.counts.to_spans());
        }
        let status = match entity_state {
            Some(EntityState::Queued) => Some(("queued", Color::DarkGray)),
            Some(EntityState::Running) => Some(("comparing...", Color::Cyan)),
            Some(EntityState::Failed) => Some(("failed", Color::Red)),
            Some(EntityState::Done) | None => None,
        };
        if let Some((text, color)) = status {
            header.push(Span::styled(
                format!(" {}", text),
                Style::default().fg(color),
            ));
        }

        let seqs = entity.map_or(&[][..], |e| &e.seqs);
        let mut children: Vec<_> = seqs
            .iter()
            .take(TREE_PAGE_SIZE)
            .filter_map(|&seq| Some(Self::build_diff_item(&state.load_diff(seq)?, seq)))
            .collect();
        let overflow = seqs.len().saturating_sub(TREE_PAGE_SIZE);
        let placeholder = match entity_state {
            _ if overflow > 0 => Some(format!("... {} more", overflow)),
            None => Some("Expand to compare".to_string()),
            Some(EntityState::Queued) => Some("Queued...".to_string()),
            Some(EntityState::Running) => Some("Comparing...".to_string()),
            Some(EntityState::Failed) => Some("Comparison failed; press → to retry".to_string()),
            Some(EntityState::Done) if seqs.is_empty() => Some("No differences".to_string()),
            Some(EntityState::Done) => None,
        };
        if let Some(text) = placeholder {
            children.push(TreeItem::new_leaf(
                format!("{}_status", item_id),
                Self::styled_line(&text, Style::default().fg(Color::DarkGray)),
            ));
        }
        Self::make_tree_item(item_id, Line::from(header), children)
    }

    fn build_diff_item(diff: &Diff, seq: u64) -> TreeItem<'static, String> {
        let item_id = format!("diff_{}", seq);
        let (header, details) = Self::format_diff(diff, &item_id);
        let style = DiffCategory::from_diff(diff).map_or(Style::default(), |c| c.style());
        let mut spans = vec![Span::styled(header, style)];
        if let Some(eid_display) = Self::format_element_ids(diff) {
            spans.push(Span::styled(
                format!(" {}", eid_display),
                Style::default().fg(Color::DarkGray),
            ));
        }
        Self::make_tree_item(item_id, Line::from(spans), details)
    }

    fn make_tree_item(
        id: String,
        line: Line<'static>,
        children: Vec<TreeItem<'static, String>>,
    ) -> TreeItem<'static, String> {
        if children.is_empty() {
            TreeItem::new_leaf(id, line)
        } else {
            TreeItem::new(id.clone(), line.clone(), children)
                .unwrap_or_else(|_| TreeItem::new_leaf(id, line))
        }
    }

    // returns the node label or relationship type of a selected entity item
    fn entity_for_selection(path: &[String]) -> Option<EntityKey> {
        let [group, item] = path else {
            return None;
        };
        match group.as_str() {
            "nodes" => Some((EntityKind::Node, item.strip_prefix("label_")?.to_string())),
            "relationships" => Some((
                EntityKind::Relationship,
                item.strip_prefix("type_")?.to_string(),
            )),
            _ => None,
        }
    }

    // extracts the "message" field from a JSON-formatted error string
    fn extract_error_message(err: &str) -> String {
        // try to extract "message": "..." from JSON error response
        if let Some(start) = err.find("\"message\"")
            && let Some(colon) = err[start..].find(':')
        {
            let after_colon = &err[start + colon + 1..];
            if let Some(quote_start) = after_colon.find('"') {
                let after_quote = &after_colon[quote_start + 1..];
                if let Some(quote_end) = after_quote.find('"') {
                    return after_quote[..quote_end].to_string();
                }
            }
        }

        // otherwise, use truncated raw message
        if err.len() > 100 {
            format!("{}...", &err[..100])
        } else {
            err.to_string()
        }
    }

    fn format_diff(diff: &Diff, item_id: &str) -> (String, Vec<TreeItem<'static, String>>) {
        let get_details = |properties: &BTreeMap<String, Value>,
                           style: Style|
         -> Vec<TreeItem<'static, String>> {
            properties
                .iter()
                .enumerate()
                .map(|(i, (k, v))| {
                    Self::format_property_item(&format!("{}_prop_{}", item_id, i), "", k, v, style)
                })
                .collect()
        };
        match diff {
            Diff::SourceNodeLabel { label } => (format!("- Node :{}", label), vec![]),
            Diff::TargetNodeLabel { label } => (format!("+ Node :{}", label), vec![]),
            Diff::SourceRelationshipType { relationship_type } => {
                (format!("- Relationship [{}]", relationship_type), vec![])
            }
            Diff::TargetRelationshipType { relationship_type } => {
                (format!("+ Relationship [{}]", relationship_type), vec![])
            }
            Diff::SourceNode {
                label,
                id,
                properties,
                ..
            } => {
                let header = format!("- (:{} {{{}}})", label, id);
                (
                    header,
                    get_details(properties, DiffCategory::Removed.style()),
                )
            }
            Diff::TargetNode {
                label,
                id,
                properties,
                ..
            } => {
                let header = format!("+ (:{} {{{}}})", label, id);
                (header, get_details(properties, DiffCategory::Added.style()))
            }
            Diff::ModifiedNode {
                label, id, changes, ..
            } => {
                let header = format!("~ (:{} {{{}}})", label, id);
                let details = Self::format_changes(item_id, changes);
                (header, details)
            }
            Diff::SourceRelationship {
                relationship_type,
                start_node,
                end_node,
                properties,
                ..
            } => {
                let header = format!(
                    "- {}-[:{}]->{}",
                    Self::format_node_ref(start_node),
                    relationship_type,
                    Self::format_node_ref(end_node)
                );
                (
                    header,
                    get_details(properties, DiffCategory::Removed.style()),
                )
            }
            Diff::TargetRelationship {
                relationship_type,
                start_node,
                end_node,
                properties,
                ..
            } => {
                let header = format!(
                    "+ {}-[:{}]->{}",
                    Self::format_node_ref(start_node),
                    relationship_type,
                    Self::format_node_ref(end_node)
                );
                (header, get_details(properties, DiffCategory::Added.style()))
            }
            Diff::ModifiedRelationship {
                relationship_type,
                start_node,
                end_node,
                changes,
                ..
            } => {
                let header = format!(
                    "~ {}-[:{}]->{}",
                    Self::format_node_ref(start_node),
                    relationship_type,
                    Self::format_node_ref(end_node)
                );
                let details = Self::format_changes(item_id, changes);
                (header, details)
            }
        }
    }

    // max width before wrapping property values
    const MAX_VALUE_WIDTH: usize = 100;

    fn format_changes(item_id: &str, changes: &[PropertyDiff]) -> Vec<TreeItem<'static, String>> {
        changes
            .iter()
            .enumerate()
            .map(|(i, c)| match c {
                PropertyDiff::Added { key, value } => Self::format_property_item(
                    &format!("{}_change_{}", item_id, i),
                    "+ ",
                    key,
                    value,
                    DiffCategory::Added.style(),
                ),
                PropertyDiff::Removed { key, value } => Self::format_property_item(
                    &format!("{}_change_{}", item_id, i),
                    "- ",
                    key,
                    value,
                    DiffCategory::Removed.style(),
                ),
                PropertyDiff::Changed { key, old, new } => Self::format_inline_diff_item(
                    &format!("{}_change_{}", item_id, i),
                    key,
                    old,
                    new,
                ),
            })
            .collect()
    }

    fn format_property_item(
        id: &str,
        prefix: &str,
        key: &str,
        value: &Value,
        style: Style,
    ) -> TreeItem<'static, String> {
        let value_str = Self::format_value(value);
        let header = format!("  {} {}: ", prefix, key);
        let header_len = header.len();

        if header_len + value_str.len() <= Self::MAX_VALUE_WIDTH {
            // short value - single line leaf
            TreeItem::new_leaf(
                id.to_string(),
                Line::from(Span::styled(format!("{}{}", header, value_str), style)),
            )
        } else {
            // long value - wrap into multiple lines
            let wrapped = Self::wrap_text(&value_str, Self::MAX_VALUE_WIDTH - 6);
            let children: Vec<_> = wrapped
                .into_iter()
                .enumerate()
                .map(|(j, line)| {
                    TreeItem::new_leaf(
                        format!("{}_{}", id, j),
                        Line::from(Span::styled(format!("      {}", line), style)),
                    )
                })
                .collect();
            let header_line = Line::from(Span::styled(format!("  {} {}:", prefix, key), style));
            Self::make_tree_item(id.to_string(), header_line, children)
        }
    }

    fn format_inline_diff_item(
        id: &str,
        key: &str,
        old: &Value,
        new: &Value,
    ) -> TreeItem<'static, String> {
        let old_str = Self::format_value(old);
        let new_str = Self::format_value(new);
        let header = format!("  ~ {}: ", key);
        let header_len = header.len();

        // check if the combined diff would be too long
        let total_len = header_len + old_str.len().max(new_str.len());
        if total_len <= Self::MAX_VALUE_WIDTH {
            // short diff - inline on single line
            let diff = TextDiff::from_chars(&old_str, &new_str);
            let mut spans = vec![Span::styled(header, DiffCategory::Modified.style())];

            for change in diff.iter_all_changes() {
                let text = change.value().to_string();
                let span = match change.tag() {
                    ChangeTag::Equal => Span::raw(text),
                    ChangeTag::Delete => Span::styled(
                        text,
                        Style::default()
                            .fg(Color::Red)
                            .add_modifier(Modifier::CROSSED_OUT),
                    ),
                    ChangeTag::Insert => Span::styled(
                        text,
                        Style::default()
                            .fg(Color::Green)
                            .add_modifier(Modifier::BOLD),
                    ),
                };
                spans.push(span);
            }

            TreeItem::new_leaf(id.to_string(), Line::from(spans))
        } else {
            // long diff - show old and new on separate wrapped lines
            let header_line = Line::from(Span::styled(
                format!("  ~ {}:", key),
                DiffCategory::Modified.style(),
            ));
            let mut children = Vec::new();

            // old value (wrapped, in red)
            let old_wrapped = Self::wrap_text(&old_str, Self::MAX_VALUE_WIDTH - 8);
            for (j, line) in old_wrapped.into_iter().enumerate() {
                children.push(TreeItem::new_leaf(
                    format!("{}_old_{}", id, j),
                    Line::from(Span::styled(
                        format!("      - {}", line),
                        Style::default().fg(Color::Red),
                    )),
                ));
            }

            // new value (wrapped, in green)
            let new_wrapped = Self::wrap_text(&new_str, Self::MAX_VALUE_WIDTH - 8);
            for (j, line) in new_wrapped.into_iter().enumerate() {
                children.push(TreeItem::new_leaf(
                    format!("{}_new_{}", id, j),
                    Line::from(Span::styled(
                        format!("      + {}", line),
                        Style::default().fg(Color::Green),
                    )),
                ));
            }

            Self::make_tree_item(id.to_string(), header_line, children)
        }
    }

    fn wrap_text(text: &str, max_width: usize) -> Vec<String> {
        if text.len() <= max_width {
            return vec![text.to_string()];
        }

        let mut lines = Vec::new();
        let mut remaining = text;
        while !remaining.is_empty() {
            if remaining.len() <= max_width {
                lines.push(remaining.to_string());
                break;
            }
            // try to break at a reasonable point (space, comma, slash)
            let break_at = remaining[..max_width]
                .rfind(|c: char| [' ', ',', '/', '&', '?'].contains(&c))
                .map(|i| i + 1)
                .unwrap_or(max_width);
            lines.push(remaining[..break_at].to_string());
            remaining = &remaining[break_at..];
        }
        lines
    }

    /// Formats element ID(s) for display. For modified diffs, shows both source and target IDs.
    fn format_element_ids(diff: &Diff) -> Option<String> {
        match diff {
            Diff::SourceNode { element_id, .. }
            | Diff::TargetNode { element_id, .. }
            | Diff::SourceRelationship { element_id, .. }
            | Diff::TargetRelationship { element_id, .. } => {
                element_id.as_ref().map(|eid| format!("[{}]", eid))
            }
            Diff::ModifiedNode {
                source_element_id,
                target_element_id,
                ..
            }
            | Diff::ModifiedRelationship {
                source_element_id,
                target_element_id,
                ..
            } => match (source_element_id.as_ref(), target_element_id.as_ref()) {
                (Some(src), Some(tgt)) => Some(format!("[source: {} | target: {}]", src, tgt)),
                (Some(src), None) => Some(format!("[source: {}]", src)),
                (None, Some(tgt)) => Some(format!("[target: {}]", tgt)),
                (None, None) => None,
            },
            _ => None,
        }
    }

    // generates a MATCH query for the selected diff's entity
    fn generate_match_query(diff: &Diff) -> Option<String> {
        match diff {
            Diff::SourceNode {
                element_id: Some(eid),
                ..
            }
            | Diff::TargetNode {
                element_id: Some(eid),
                ..
            } => Some(format!("MATCH (n) WHERE elementId(n) = '{}' RETURN n", eid)),
            Diff::ModifiedNode {
                source_element_id,
                target_element_id,
                ..
            } => {
                let src = source_element_id.as_deref()?;
                let tgt = target_element_id.as_deref()?;
                Some(format!(
                    "// source\nMATCH (n) WHERE elementId(n) = '{}' RETURN n\n\
                     // target\nMATCH (n) WHERE elementId(n) = '{}' RETURN n",
                    src, tgt
                ))
            }
            Diff::SourceRelationship {
                element_id: Some(eid),
                ..
            }
            | Diff::TargetRelationship {
                element_id: Some(eid),
                ..
            } => Some(format!(
                "MATCH ()-[r]->() WHERE elementId(r) = '{}' RETURN r",
                eid
            )),
            Diff::ModifiedRelationship {
                source_element_id,
                target_element_id,
                ..
            } => {
                let src = source_element_id.as_deref()?;
                let tgt = target_element_id.as_deref()?;
                Some(format!(
                    "// source\nMATCH ()-[r]->() WHERE elementId(r) = '{}' RETURN r\n\
                     // target\nMATCH ()-[r]->() WHERE elementId(r) = '{}' RETURN r",
                    src, tgt
                ))
            }
            _ => None,
        }
    }

    // finds the diff corresponding to a tree selection path by reading from sled
    // tree item IDs encode the sled sequence key so lookups are O(1)
    fn find_diff_by_tree_path(state: &TuiState, path: &[String]) -> Option<Diff> {
        let seq = match path {
            // diff path: ["nodes" | "relationships", "label_X" | "type_X", "diff_{seq}", ..]
            [_, _, item, ..] => item.strip_prefix("diff_")?,
            // schema path: ["schema", "schema_{seq}"]
            [group, item] if group == "schema" => item.strip_prefix("schema_")?,
            _ => return None,
        };
        state.load_diff(seq.parse().ok()?)
    }

    fn format_node_ref(node: &NodeRef) -> String {
        let labels = if node.labels.is_empty() {
            String::new()
        } else {
            format!(":{}", node.labels.join(":"))
        };
        if node.properties.is_empty() {
            format!("({})", labels)
        } else {
            let props: Vec<_> = node
                .properties
                .iter()
                .map(|(k, v)| format!("{}: {}", k, Self::format_value(v)))
                .collect();
            format!("({} {{{}}})", labels, props.join(", "))
        }
    }

    fn format_value(v: &Value) -> String {
        match v {
            Value::String(s) => format!("\"{}\"", s),
            Value::Array(arr) => serde_json::to_string(arr).unwrap_or_default(),
            _ => v.to_string(),
        }
    }

    fn styled_line(text: &str, style: Style) -> Line<'static> {
        Line::from(Span::styled(text.to_string(), style))
    }
}

#[async_trait]
impl DiffWriter for TuiWriter {
    async fn write(&mut self, diff: &Diff) -> Result<(), Box<dyn Error + Send + Sync>> {
        let _ = self.sender.send(TuiMessage::Diff(diff.clone()));
        Ok(())
    }

    async fn summarize(&mut self) -> Result<DiffSummary, Box<dyn Error + Send + Sync>> {
        self.wait_for_exit().await?;
        let state = self.state.lock().map_err(|e| e.to_string())?;
        Ok(state.summary.clone())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_index_groups_diffs_by_entity() {
        let node = Diff::TargetNode {
            label: "Person".into(),
            id: "Alice".into(),
            element_id: None,
            properties: BTreeMap::new(),
        };
        let rel = Diff::SourceRelationship {
            relationship_type: "KNOWS".into(),
            element_id: None,
            start_node: NodeRef {
                labels: vec!["Person".into()],
                properties: BTreeMap::new(),
            },
            end_node: NodeRef {
                labels: vec!["Person".into()],
                properties: BTreeMap::new(),
            },
            properties: BTreeMap::new(),
        };
        let mut index = DiffIndex::default();
        index.update_with_diff(&node, 0);
        index.update_with_diff(&rel, 1);
        index.update_with_diff(
            &Diff::TargetNodeLabel {
                label: "Award".into(),
            },
            2,
        );

        let person = &index.entities[&(EntityKind::Node, "Person".to_string())];
        assert_eq!((person.seqs.as_slice(), person.counts.added), (&[0][..], 1));
        let knows = &index.entities[&(EntityKind::Relationship, "KNOWS".to_string())];
        assert_eq!((knows.seqs.as_slice(), knows.counts.removed), (&[1][..], 1));
        assert_eq!(index.schema_seqs, vec![2]);
    }

    #[test]
    fn test_discard_entity_resets_partial_diffs() {
        let node = |id: &str| Diff::TargetNode {
            label: "Person".into(),
            id: id.into(),
            element_id: None,
            properties: BTreeMap::new(),
        };
        let mut state = TuiState::new();
        let other = Diff::ModifiedNode {
            label: "Movie".into(),
            id: "Matrix".into(),
            source_element_id: None,
            target_element_id: None,
            changes: Vec::new(),
        };
        for diff in [node("Alice"), node("Bob"), other] {
            state.summary.update(&diff);
            state.store_diff(diff);
        }

        let key = (EntityKind::Node, "Person".to_string());
        state.discard_entity(&key);

        assert!(!state.index.entities.contains_key(&key));
        assert!(state.load_diff(0).is_none() && state.load_diff(1).is_none());
        assert!(state.load_diff(2).is_some());
        assert_eq!(
            (state.summary.nodes_added, state.summary.nodes_modified),
            (0, 1)
        );
        assert!(!state.summary.nodes_by_label.contains_key("Person"));

        // a retry stores its diffs once
        state.summary.update(&node("Alice"));
        state.store_diff(node("Alice"));
        assert_eq!(state.index.entities[&key].seqs.len(), 1);
        assert_eq!(state.summary.nodes_added, 1);
    }

    #[test]
    fn test_entity_for_selection() {
        let path = |p: &[&str]| p.iter().map(|s| s.to_string()).collect::<Vec<_>>();
        assert_eq!(
            TuiWriter::entity_for_selection(&path(&["nodes", "label_Person"])),
            Some((EntityKind::Node, "Person".to_string()))
        );
        assert_eq!(
            TuiWriter::entity_for_selection(&path(&["relationships", "type_KNOWS"])),
            Some((EntityKind::Relationship, "KNOWS".to_string()))
        );
        assert_eq!(TuiWriter::entity_for_selection(&path(&["nodes"])), None);
        assert_eq!(
            TuiWriter::entity_for_selection(&path(&["nodes", "label_Person", "diff_0"])),
            None
        );
    }
}
