use std::env;
use std::net::IpAddr;
use std::path::PathBuf;

#[derive(Clone, Debug)]
pub struct Config {
    pub host: String,
    pub port: u16,
    pub data_dir: PathBuf,
    pub quiet: bool,
    pub tls_cert: Option<PathBuf>,
    pub tls_key: Option<PathBuf>,
}

impl Config {
    pub fn from_env_and_args() -> Self {
        let mut host = env::var("MONGORUST_HOST").unwrap_or_else(|_| "127.0.0.1".to_string());
        let mut port: u16 = env::var("MONGORUST_PORT")
            .ok()
            .and_then(|v| v.parse().ok())
            .unwrap_or(27018);
        let mut data_dir = env::var("MONGORUST_DATA_DIR")
            .map(PathBuf::from)
            .unwrap_or_else(|_| PathBuf::from("./data"));
        let mut quiet = false;
        let mut tls_cert: Option<PathBuf> = env::var("MONGORUST_TLS_CERT").ok().map(PathBuf::from);
        let mut tls_key: Option<PathBuf> = env::var("MONGORUST_TLS_KEY").ok().map(PathBuf::from);

        let mut args = env::args().skip(1);
        while let Some(arg) = args.next() {
            match arg.as_str() {
                "--host" | "-H" => {
                    if let Some(v) = args.next() {
                        host = v;
                    }
                }
                "--port" | "-p" => {
                    if let Some(v) = args.next() {
                        if let Ok(p) = v.parse() {
                            port = p;
                        } else {
                            eprintln!("invalid port: {v}");
                            std::process::exit(2);
                        }
                    }
                }
                "--data-dir" | "--dbpath" | "-d" => {
                    if let Some(v) = args.next() {
                        data_dir = PathBuf::from(v);
                    }
                }
                "--quiet" | "-q" => quiet = true,
                "--tls-cert" => { if let Some(v) = args.next() { tls_cert = Some(PathBuf::from(v)); } }
                "--tls-key" => { if let Some(v) = args.next() { tls_key = Some(PathBuf::from(v)); } }
                "--help" | "-h" => {
                    print_help();
                    std::process::exit(0);
                }
                "--version" | "-V" => {
                    println!("mongorust {}", env!("CARGO_PKG_VERSION"));
                    std::process::exit(0);
                }
                other => {
                    // support --port=27018 style
                    if let Some(v) = other.strip_prefix("--port=") {
                        if let Ok(p) = v.parse() {
                            port = p;
                        }
                    } else if let Some(v) = other.strip_prefix("--host=") {
                        host = v.to_string();
                    } else if let Some(v) = other.strip_prefix("--data-dir=") {
                        data_dir = PathBuf::from(v);
                    } else if let Some(v) = other.strip_prefix("--dbpath=") {
                        data_dir = PathBuf::from(v);
                    } else {
                        eprintln!("unknown argument: {other}");
                        print_help();
                        std::process::exit(2);
                    }
                }
            }
        }

        // Basic sanity: don't bind to the well-known mongo default by accident?
        // We allow it if the user explicitly asked, but warn.
        if port == 27017 {
            eprintln!("warning: port 27017 is the default MongoDB port; make sure it is not already in use.");
        }
        if host.parse::<IpAddr>().is_err() && host != "localhost" {
            eprintln!("warning: host '{host}' does not look like an IP address; attempting to bind anyway.");
        }

        Self {
            host,
            port,
            data_dir,
            quiet,
            tls_cert,
            tls_key,
        }
    }

    pub fn addr(&self) -> String {
        format!("{}:{}", self.host, self.port)
    }
}

fn print_help() {
    println!("MongoRust - a lightweight MongoDB-compatible server (no GUI)");
    println!();
    println!("USAGE:");
    println!("  mongorust [OPTIONS]");
    println!();
    println!("OPTIONS:");
    println!("  -H, --host <HOST>        Bind host (default: 127.0.0.1, env: MONGORUST_HOST)");
    println!("  -p, --port <PORT>        Bind port (default: 27018, env: MONGORUST_PORT)");
    println!("  -d, --data-dir <PATH>    Data directory (default: ./data, env: MONGORUST_DATA_DIR)");
    println!("      --dbpath <PATH>      Alias for --data-dir");
    println!("      --tls-cert <PATH>    TLS certificate PEM (env: MONGORUST_TLS_CERT)");
    println!("      --tls-key <PATH>     TLS private key PEM (env: MONGORUST_TLS_KEY)");
    println!("  -q, --quiet              Reduce log output");
    println!("  -h, --help               Show this help");
    println!("  -V, --version            Show version");
    println!();
    println!("NOTES:");
    println!("  - Default port is 27018 to avoid conflicting with an existing MongoDB on 27017.");
    println!("  - Built for non-AVX (baseline x86-64) compatibility.");
    println!("  - Connect with MongoDB Compass: mongodb://127.0.0.1:27018");
    println!("  - With TLS: mongodb://127.0.0.1:27018/?tls=true&tlsCAFile=<ca.pem>");
}
