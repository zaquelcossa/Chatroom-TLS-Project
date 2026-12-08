
use native_tls::{Certificate, TlsConnector};
use std::env;
use std::fs;
use std::io::{self, Read, Write};
use std::net::TcpStream;
use std::sync::mpsc;
use std::thread;
use std::time::Duration;

fn main() {
    // Get server address from command-line argument,
    // or use localhost by default.
    let address = env::args()
        .nth(1)
        .unwrap_or_else(|| "127.0.0.1:3500".to_string());

    println!("Connecting to {}...", address);

    // Load the server certificate so the client can verify it.
    let certificate_data = match fs::read("certs/cert.pem") {
        Ok(data) => data,
        Err(error) => {
            eprintln!("Could not load server certificate: {}", error);
            return;
        }
    };

    let certificate = match Certificate::from_pem(&certificate_data) {
        Ok(cert) => cert,
        Err(error) => {
            eprintln!("Invalid server certificate: {}", error);
            return;
        }
    };

    // Configure TLS to trust our server certificate.
    let mut builder = TlsConnector::builder();
    builder.add_root_certificate(certificate);

    let connector = match builder.build() {
        Ok(connector) => connector,
        Err(error) => {
            eprintln!("Could not create TLS connector: {}", error);
            return;
        }
    };

    // Establish ordinary TCP connection first.
    let tcp_stream = match TcpStream::connect(&address) {
        Ok(stream) => stream,
        Err(error) => {
            eprintln!("Could not connect to server: {}", error);
            return;
        }
    };

    // Establish encrypted TLS connection.
    // The certificate was generated with CN=localhost.
    let tls_stream = match connector.connect("localhost", tcp_stream) {
        Ok(stream) => stream,
        Err(error) => {
            eprintln!("TLS connection failed: {}", error);
            return;
        }
    };

    println!("Connected securely to Chatroom using TLS!");
    println!("Type /help to see available commands.");

    // Set a short read timeout so the connection thread
    // can also check for outgoing messages.
    if let Err(error) = tls_stream
        .get_ref()
        .set_read_timeout(Some(Duration::from_millis(100)))
    {
        eprintln!("Could not set read timeout: {}", error);
        return;
    }

    // Channel for sending commands to the TLS connection thread.
    let (tx, rx) = mpsc::channel::<String>();

    // Background thread owns the TLS connection.
    thread::spawn(move || {
        let mut stream = tls_stream;
        let mut line = Vec::new();
        let mut byte = [0u8; 1];

        loop {
            // Send any waiting outgoing commands.
            while let Ok(message) = rx.try_recv() {
                if let Err(error) = stream.write_all(message.as_bytes()) {
                    eprintln!("\nError sending message: {}", error);
                    return;
                }

                if let Err(error) = stream.flush() {
                    eprintln!("\nError flushing connection: {}", error);
                    return;
                }
            }

            // Read incoming server data.
            match stream.read(&mut byte) {
                Ok(0) => {
                    println!("\nDisconnected from server.");
                    break;
                }

                Ok(_) => {
                    line.push(byte[0]);

                    if line.ends_with(b"\r\n") {
                        let message = String::from_utf8_lossy(&line);
                        print!("{}", message);
                        let _ = io::stdout().flush();
                        line.clear();
                    }
                }

                Err(ref error)
                    if error.kind() == io::ErrorKind::WouldBlock
                        || error.kind() == io::ErrorKind::TimedOut =>
                {
                    continue;
                }

                Err(ref error) if error.kind() == io::ErrorKind::Interrupted => {
                    continue;
                }

                Err(error) => {
                    eprintln!("\nError receiving message: {}", error);
                    break;
                }
            }
        }
    });

    // Sending loop
    let stdin = io::stdin();

    loop {
        print!("> ");
        let _ = io::stdout().flush();

        let mut input = String::new();

        if stdin.read_line(&mut input).is_err() {
            println!("Error reading input.");
            break;
        }

        // Remove only the line ending.
        let command = input
            .trim_end_matches('\n')
            .trim_end_matches('\r');

        if command.is_empty() {
            continue;
        }

        if command == "/help" {
            println!("Available commands:");
            println!("  /join username          Join the chatroom");
            println!("  /public message         Send a public message");
            println!("  /private user message   Send a private message");
            println!("  /exit                   Exit the chatroom");
            println!("  /help                   Show available commands");
            continue;
        }

        let protocol_message = if let Some(username) = command.strip_prefix("/join ") {
            format!("JOIN {}", username)
        } else if command == "/join" {
            "JOIN".to_string()
        } else if let Some(message) = command.strip_prefix("/public ") {
            format!("PUBLIC {}", message)
        } else if command == "/public" {
            "PUBLIC".to_string()
        } else if let Some(arguments) = command.strip_prefix("/private ") {
            match arguments.split_once(' ') {
                Some((recipient, message)) => {
                    format!("PRIVATE {} {}", recipient, message)
                }
                None => format!("PRIVATE {}", arguments),
            }
        } else if command == "/private" {
            "PRIVATE".to_string()
        } else if command == "/exit" {
            "EXIT".to_string()
        } else {
            println!("Unknown command. Type /help for help.");
            continue;
        };

        // Send protocol command through the TLS connection thread.
        let outgoing = format!("{}\r\n", protocol_message);

        if tx.send(outgoing).is_err() {
            println!("Connection to server was lost.");
            break;
        }

        if command == "/exit" {
            println!("Exiting chatroom...");
            break;
        }
    }
}
