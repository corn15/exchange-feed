use std::collections::HashMap;
use std::io;
use std::time::Duration;

use anyhow::{Context, Result};
use crossterm::event::{self, Event, KeyCode, KeyEventKind};
use crossterm::execute;
use crossterm::terminal::{
    EnterAlternateScreen, LeaveAlternateScreen, disable_raw_mode, enable_raw_mode,
};
use ratatui::Terminal;
use ratatui::backend::CrosstermBackend;
use ratatui::layout::{Constraint, Direction, Layout};
use ratatui::prelude::{Color, Frame, Modifier, Style};
use ratatui::text::{Line, Span};
use ratatui::widgets::{Block, Borders, Cell, Paragraph, Row, Table, Wrap};
use tokio::sync::{broadcast, watch};
use tracing::info;

use crate::instrument::InstrumentSpec;
use crate::model::{FeatureSnapshot, PriceLevel, TuiBookSnapshot};

pub async fn run_tui(
    symbols: Vec<String>,
    instrument_specs: HashMap<String, InstrumentSpec>,
    depth_levels: usize,
    refresh_hz: f64,
    mut feature_rx: broadcast::Receiver<FeatureSnapshot>,
    mut book_rx: broadcast::Receiver<TuiBookSnapshot>,
    mut shutdown_rx: watch::Receiver<bool>,
    shutdown_tx: watch::Sender<bool>,
) -> Result<()> {
    enable_raw_mode().context("enable terminal raw mode failed")?;
    let mut stdout = io::stdout();
    execute!(stdout, EnterAlternateScreen).context("enter alternate screen failed")?;
    let backend = CrosstermBackend::new(stdout);
    let mut terminal = Terminal::new(backend).context("create tui terminal failed")?;
    terminal.clear().context("clear tui terminal failed")?;
    info!("tui started");

    let run_result = run_tui_loop(
        &mut terminal,
        symbols,
        instrument_specs,
        depth_levels,
        refresh_hz,
        &mut feature_rx,
        &mut book_rx,
        &mut shutdown_rx,
        &shutdown_tx,
    )
    .await;

    let _ = disable_raw_mode();
    let _ = execute!(terminal.backend_mut(), LeaveAlternateScreen);
    let _ = terminal.show_cursor();
    info!("tui stopped");
    run_result
}

async fn run_tui_loop(
    terminal: &mut Terminal<CrosstermBackend<io::Stdout>>,
    symbols: Vec<String>,
    instrument_specs: HashMap<String, InstrumentSpec>,
    depth_levels: usize,
    refresh_hz: f64,
    feature_rx: &mut broadcast::Receiver<FeatureSnapshot>,
    book_rx: &mut broadcast::Receiver<TuiBookSnapshot>,
    shutdown_rx: &mut watch::Receiver<bool>,
    shutdown_tx: &watch::Sender<bool>,
) -> Result<()> {
    let mut selected_symbol_idx = 0_usize;
    let mut features_by_symbol: HashMap<String, FeatureSnapshot> = HashMap::new();
    let mut books_by_symbol: HashMap<String, TuiBookSnapshot> = HashMap::new();
    let frame_ms = ((1_000.0 / refresh_hz.max(1.0)).round() as u64).max(16);
    let mut draw_tick = tokio::time::interval(Duration::from_millis(frame_ms));
    draw_tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);

    loop {
        tokio::select! {
            _ = shutdown_rx.changed() => {
                if *shutdown_rx.borrow() {
                    break;
                }
            }
            maybe_snapshot = feature_rx.recv() => {
                match maybe_snapshot {
                    Ok(snapshot) => {
                        features_by_symbol.insert(snapshot.instrument.clone(), snapshot);
                    }
                    Err(broadcast::error::RecvError::Lagged(_)) => {}
                    Err(broadcast::error::RecvError::Closed) => break,
                }
            }
            maybe_book = book_rx.recv() => {
                match maybe_book {
                    Ok(snapshot) => {
                        books_by_symbol.insert(snapshot.instrument.clone(), snapshot);
                    }
                    Err(broadcast::error::RecvError::Lagged(_)) => {}
                    Err(broadcast::error::RecvError::Closed) => break,
                }
            }
            _ = draw_tick.tick() => {
                if handle_input(&symbols, &mut selected_symbol_idx, shutdown_tx)? {
                    break;
                }
                terminal.draw(|frame| {
                    draw_ui(
                        frame,
                        &symbols,
                        selected_symbol_idx,
                        &instrument_specs,
                        depth_levels,
                        &features_by_symbol,
                        &books_by_symbol,
                    );
                }).context("draw frame failed")?;
            }
        }
    }
    Ok(())
}

fn handle_input(
    symbols: &[String],
    selected_symbol_idx: &mut usize,
    shutdown_tx: &watch::Sender<bool>,
) -> Result<bool> {
    while event::poll(Duration::from_millis(0)).context("poll keyboard event failed")? {
        let Event::Key(key) = event::read().context("read keyboard event failed")? else {
            continue;
        };
        if key.kind != KeyEventKind::Press {
            continue;
        }
        match key.code {
            KeyCode::Char('q') => {
                let _ = shutdown_tx.send(true);
                return Ok(true);
            }
            KeyCode::Tab | KeyCode::Down | KeyCode::Right | KeyCode::Char('j') => {
                if !symbols.is_empty() {
                    *selected_symbol_idx = (*selected_symbol_idx + 1) % symbols.len();
                }
            }
            KeyCode::Up | KeyCode::Left | KeyCode::Char('k') => {
                if !symbols.is_empty() {
                    *selected_symbol_idx =
                        (*selected_symbol_idx + symbols.len() - 1) % symbols.len();
                }
            }
            _ => {}
        }
    }
    Ok(false)
}

fn draw_ui(
    frame: &mut Frame,
    symbols: &[String],
    selected_symbol_idx: usize,
    instrument_specs: &HashMap<String, InstrumentSpec>,
    depth_levels: usize,
    features_by_symbol: &HashMap<String, FeatureSnapshot>,
    books_by_symbol: &HashMap<String, TuiBookSnapshot>,
) {
    let sections = Layout::default()
        .direction(Direction::Vertical)
        .constraints([Constraint::Length(3), Constraint::Min(0)])
        .split(frame.area());

    let selected_symbol = symbols
        .get(selected_symbol_idx)
        .map(String::as_str)
        .unwrap_or("-");
    let symbols_line = render_symbols_line(symbols, selected_symbol_idx);
    let header = Paragraph::new(vec![
        Line::from("exchange-feed TUI  |  q: quit  |  Tab/j/k: switch symbol"),
        symbols_line,
    ])
    .block(Block::default().title("Controls").borders(Borders::ALL));
    frame.render_widget(header, sections[0]);

    let content = Layout::default()
        .direction(Direction::Horizontal)
        .constraints([Constraint::Percentage(56), Constraint::Percentage(44)])
        .split(sections[1]);

    let tick_size = instrument_specs
        .get(selected_symbol)
        .map(|value| value.tick_size)
        .unwrap_or(1.0);
    let book = books_by_symbol.get(selected_symbol);
    let feature = features_by_symbol.get(selected_symbol);

    let asks = book.map(|value| value.asks.as_slice()).unwrap_or(&[]);
    let bids = book.map(|value| value.bids.as_slice()).unwrap_or(&[]);
    let mut rows = Vec::with_capacity(depth_levels);
    for idx in 0..depth_levels {
        let ask = asks.get(idx);
        let bid = bids.get(idx);
        rows.push(Row::new(vec![
            Cell::from(
                ask.map(|level| format_price(level, tick_size))
                    .unwrap_or_else(|| "-".to_string()),
            ),
            Cell::from(
                ask.map(|level| format!("{:.6}", level.size))
                    .unwrap_or_else(|| "-".to_string()),
            ),
            Cell::from(
                bid.map(|level| format_price(level, tick_size))
                    .unwrap_or_else(|| "-".to_string()),
            ),
            Cell::from(
                bid.map(|level| format!("{:.6}", level.size))
                    .unwrap_or_else(|| "-".to_string()),
            ),
        ]));
    }

    let book_table = Table::new(
        rows,
        [
            Constraint::Length(15),
            Constraint::Length(14),
            Constraint::Length(15),
            Constraint::Length(14),
        ],
    )
    .header(Row::new(vec![
        Cell::from(Span::styled(
            "Ask Px",
            Style::default()
                .fg(Color::LightRed)
                .add_modifier(Modifier::BOLD),
        )),
        Cell::from(Span::styled(
            "Ask Sz",
            Style::default()
                .fg(Color::LightRed)
                .add_modifier(Modifier::BOLD),
        )),
        Cell::from(Span::styled(
            "Bid Px",
            Style::default()
                .fg(Color::LightGreen)
                .add_modifier(Modifier::BOLD),
        )),
        Cell::from(Span::styled(
            "Bid Sz",
            Style::default()
                .fg(Color::LightGreen)
                .add_modifier(Modifier::BOLD),
        )),
    ]))
    .column_spacing(1)
    .block(
        Block::default()
            .title(format!("Order Book Top {depth_levels} | {selected_symbol}"))
            .borders(Borders::ALL),
    );
    frame.render_widget(book_table, content[0]);

    let mut feature_lines = Vec::new();
    feature_lines.push(Line::from(format!("symbol: {selected_symbol}")));
    if let Some(snapshot) = feature {
        feature_lines.push(Line::from(format!("exchange: {}", snapshot.exchange)));
        feature_lines.push(Line::from(format!("seq: {}", snapshot.seq)));
        feature_lines.push(Line::from(format!("ts_recv_ms: {}", snapshot.ts_recv_ms)));
        feature_lines.push(Line::from(format!(
            "ts_exch_ms: {}",
            fmt_opt_i64(snapshot.ts_exch_ms)
        )));
        feature_lines.push(Line::from(format!(
            "latency_ms: {}",
            snapshot
                .ts_exch_ms
                .map(|ts| snapshot.ts_recv_ms - ts)
                .map(|value| value.to_string())
                .unwrap_or_else(|| "-".to_string())
        )));
        feature_lines.push(Line::from(format!(
            "mid_price: {}",
            fmt_opt_f64(snapshot.mid_price)
        )));
        feature_lines.push(Line::from(format!(
            "micro_price: {}",
            fmt_opt_f64(snapshot.micro_price)
        )));
        feature_lines.push(Line::from(format!(
            "micro-mid: {}",
            fmt_opt_f64(snapshot.microprice_divergence)
        )));
        feature_lines.push(Line::from(format!(
            "tick_intensity: {}",
            fmt_opt_f64(snapshot.tick_intensity)
        )));
        feature_lines.push(Line::from(format!(
            "sample_entropy: {}",
            fmt_opt_f64(snapshot.sample_entropy)
        )));
        feature_lines.push(Line::from(format!(
            "permutation_entropy: {}",
            fmt_opt_f64(snapshot.permutation_entropy)
        )));
        feature_lines.push(Line::from(format!(
            "contract_price_entropy: {}",
            fmt_opt_f64(snapshot.contract_price_entropy)
        )));
        feature_lines.push(Line::from(format!(
            "hurst_exponent: {}",
            fmt_opt_f64(snapshot.hurst_exponent)
        )));
    } else {
        feature_lines.push(Line::from("waiting for feature stream..."));
    }
    if let Some(book_snapshot) = book {
        feature_lines.push(Line::from(format!("book_seq: {}", book_snapshot.seq)));
        feature_lines.push(Line::from(format!(
            "book_ts_recv_ms: {}",
            book_snapshot.ts_recv_ms
        )));
    }

    let feature_panel = Paragraph::new(feature_lines)
        .wrap(Wrap { trim: true })
        .block(Block::default().title("Features").borders(Borders::ALL));
    frame.render_widget(feature_panel, content[1]);
}

fn render_symbols_line(symbols: &[String], selected_symbol_idx: usize) -> Line<'static> {
    if symbols.is_empty() {
        return Line::from("no symbols");
    }
    let mut spans = Vec::with_capacity(symbols.len().saturating_mul(2));
    for (idx, symbol) in symbols.iter().enumerate() {
        let style = if idx == selected_symbol_idx {
            Style::default()
                .fg(Color::Yellow)
                .add_modifier(Modifier::BOLD)
        } else {
            Style::default()
        };
        spans.push(Span::styled(symbol.clone(), style));
        if idx + 1 != symbols.len() {
            spans.push(Span::raw("  "));
        }
    }
    Line::from(spans)
}

fn format_price(level: &PriceLevel, tick_size: f64) -> String {
    format!("{:.8}", (level.price_ticks as f64) * tick_size)
}

fn fmt_opt_f64(value: Option<f64>) -> String {
    value
        .map(|number| format!("{number:.8}"))
        .unwrap_or_else(|| "-".to_string())
}

fn fmt_opt_i64(value: Option<i64>) -> String {
    value
        .map(|number| number.to_string())
        .unwrap_or_else(|| "-".to_string())
}
