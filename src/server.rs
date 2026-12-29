use crate::commands::{handle_message, new_connection_state};
use crate::config::Config;
use crate::storage::Storage;
use crate::wire::parse_message;
use std::fs::File;
use std::io::{self, BufReader};
use std::path::Path;
use std::sync::atomic::{AtomicI32, Ordering};
use std::sync::Arc;
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};
use tokio::net::TcpListener;
use tokio::signal;

static REQUEST_ID_COUNTER: AtomicI32 = AtomicI32::new(1);

pub async fn run(config: Config) -> io::Result<()> {
    let storage = Storage::open(config.data_dir.clone())?;
    let addr = config.addr();
    let listener = TcpListener::bind(&addr).await?;

    let tls_acceptor = match (&config.tls_cert, &config.tls_key) {
        (Some(cert), Some(key)) => Some(load_tls_acceptor(cert, key)?),
        (None, None) => None,
        _ => {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "both --tls-cert and --tls-key must be provided together",
            ))
        }
    };

    if tls_acceptor.is_some() {
        eprintln!("mongorust listening on mongodb://{} (TLS enabled)", addr);
        eprintln!("ready (connect with TLS, e.g. mongodb://{}?tls=true)", addr);
    } else {
        eprintln!("mongorust listening on mongodb://{}", addr);
        eprintln!("ready (Compass can connect to this address)");
    }

    let storage = Arc::new(storage);
    let quiet = config.quiet;
    let tls_acceptor = tls_acceptor.map(Arc::new);

    loop {
        tokio::select! {
            accept_res = listener.accept() => {
                let (socket, peer) = accept_res?;
                if !quiet {
                    eprintln!("connection from {}", peer);
                }
                let st = storage.clone();
                let acceptor = tls_acceptor.clone();
                tokio::spawn(async move {
                    let res = if let Some(acceptor) = acceptor {
                        match acceptor.accept(socket).await {
                            Ok(tls_stream) => handle_connection(tls_stream, st).await,
                            Err(e) => Err(io::Error::new(io::ErrorKind::Other, format!("tls handshake: {e}"))),
                        }
                    } else {
                        handle_connection(socket, st).await
                    };
                    if let Err(e) = res {
                        let kind = e.kind();
                        if kind != io::ErrorKind::UnexpectedEof
                            && kind != io::ErrorKind::ConnectionReset
                            && kind != io::ErrorKind::BrokenPipe
                        {
                            eprintln!("connection error ({}): {}", peer, e);
                        }
                    }
                });
            }
            _ = ctrl_c() => {
                eprintln!("shutting down...");
                break;
            }
        }
    }

    Ok(())
}

fn load_tls_acceptor(cert_path: &Path, key_path: &Path) -> io::Result<tokio_rustls::TlsAcceptor> {
    let cert_file = File::open(cert_path).map_err(|e| io::Error::new(e.kind(), format!("open cert {}: {e}", cert_path.display())))?;
    let mut cert_reader = BufReader::new(cert_file);
    let certs: Vec<_> = rustls_pemfile::certs(&mut cert_reader)
        .collect::<Result<Vec<_>, _>>()
        .map_err(|e| io::Error::new(io::ErrorKind::InvalidInput, format!("read certs: {e}")))?;
    if certs.is_empty() {
        return Err(io::Error::new(io::ErrorKind::InvalidInput, "no certificates found in cert file"));
    }

    let key_file = File::open(key_path).map_err(|e| io::Error::new(e.kind(), format!("open key {}: {e}", key_path.display())))?;
    let mut key_reader = BufReader::new(key_file);
    let key = rustls_pemfile::private_key(&mut key_reader)
        .map_err(|e| io::Error::new(io::ErrorKind::InvalidInput, format!("read private key: {e}")))?
        .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidInput, "no private key found in key file"))?;

    let provider = rustls::crypto::ring::default_provider();
    let server_config = rustls::ServerConfig::builder_with_provider(Arc::new(provider))
        .with_safe_default_protocol_versions()
        .map_err(|e| io::Error::new(io::ErrorKind::InvalidInput, format!("tls versions: {e}")))?
        .with_no_client_auth()
        .with_single_cert(certs, key)
        .map_err(|e| io::Error::new(io::ErrorKind::InvalidInput, format!("tls config: {e}")))?;

    Ok(tokio_rustls::TlsAcceptor::from(Arc::new(server_config)))
}

async fn ctrl_c() {
    let _ = signal::ctrl_c().await;
}

async fn handle_connection<S>(mut socket: S, storage: Arc<Storage>) -> io::Result<()>
where
    S: AsyncRead + AsyncWrite + Unpin,
{
    let mut conn = new_connection_state();
    loop {
        let mut len_buf = [0u8; 4];
        match socket.read_exact(&mut len_buf).await {
            Ok(_) => {}
            Err(e) if e.kind() == io::ErrorKind::UnexpectedEof => return Ok(()),
            Err(e) => return Err(e),
        }
        let message_length = i32::from_le_bytes(len_buf) as usize;
        if message_length < 16 || message_length > 48_000_000 {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                format!("invalid message length: {}", message_length),
            ));
        }

        let mut buf = vec![0u8; message_length];
        buf[0..4].copy_from_slice(&len_buf);
        socket.read_exact(&mut buf[4..]).await?;

        let msg = match parse_message(&buf) {
            Ok(m) => m,
            Err(e) => {
                eprintln!("failed to parse message: {}", e);
                continue;
            }
        };

        let resp_id = REQUEST_ID_COUNTER.fetch_add(1, Ordering::Relaxed);
        let response = handle_message(&msg, &storage, resp_id, &mut conn)?;
        socket.write_all(&response).await?;
    }
}
