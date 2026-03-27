use tracing_subscriber::EnvFilter;

pub fn init_tracing(enable_tui: bool) {
    let env_filter = EnvFilter::try_from_default_env()
        .unwrap_or_else(|_| "exchange_feed=info,tower=warn".into());

    if enable_tui {
        // When running a TUI, writing logs to the terminal will corrupt the screen.
        // Send them to a file instead.
        let log_path = std::path::PathBuf::from("exchange-feed.log");
        let make_writer = move || {
            let file = std::fs::OpenOptions::new()
                .create(true)
                .append(true)
                .open(&log_path)
                .unwrap_or_else(|err| panic!("open log file {}: {err}", log_path.display()));
            std::io::BufWriter::new(file)
        };
        tracing_subscriber::fmt()
            .with_env_filter(env_filter)
            .with_target(false)
            .with_ansi(false)
            .compact()
            .with_writer(make_writer)
            .init();
    } else {
        tracing_subscriber::fmt()
            .with_env_filter(env_filter)
            .with_target(false)
            .compact()
            .init();
    }
}
