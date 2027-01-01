//! A TCP proxy between a bridge's pool and PostgreSQL that can cut one `COMMIT`: either its answer
//! is lost after the commit has landed, or the commit never reaches the server. Every other
//! statement, and every later connection, passes through untouched. The client must connect with
//! TLS off.

use std::io::{self, Read, Write};
use std::net::{Shutdown, TcpListener, TcpStream};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};

/// Work done between the two attempts of a commit whose answer was lost.
pub(crate) type Between = Box<dyn FnOnce() + Send>;

/// What to do with the next `COMMIT`.
pub(crate) enum Cut {
    /// Forward it, wait for the server's answer, drop the answer, run the closure, close.
    LoseAnswer(Between),
    /// Close the connection before the `COMMIT` reaches the server.
    NeverSend,
}

pub(crate) struct CommitCut {
    port: u16,
    armed: Arc<Mutex<Option<Cut>>>,
}

impl CommitCut {
    /// A proxy to the PostgreSQL server on `127.0.0.1:<server_port>`.
    pub(crate) fn start(server_port: u16) -> CommitCut {
        let listener = TcpListener::bind("127.0.0.1:0").expect("proxy listener");
        let port = listener.local_addr().expect("proxy address").port();
        let armed: Arc<Mutex<Option<Cut>>> = Arc::default();
        let shared = Arc::clone(&armed);
        std::thread::spawn(move || {
            for client in listener.incoming() {
                let Ok(client) = client else { return };
                let server = TcpStream::connect(("127.0.0.1", server_port)).expect("server");
                serve(client, server, Arc::clone(&shared));
            }
        });
        CommitCut { port, armed }
    }

    pub(crate) fn port(&self) -> u16 {
        self.port
    }

    /// Cut the next `COMMIT` sent through the proxy.
    pub(crate) fn arm(&self, cut: Cut) {
        *self.armed.lock().unwrap() = Some(cut);
    }

    /// Whether the armed cut has been made.
    pub(crate) fn fired(&self) -> bool {
        self.armed.lock().unwrap().is_none()
    }
}

fn close(a: &TcpStream, b: &TcpStream) {
    let _ = a.shutdown(Shutdown::Both);
    let _ = b.shutdown(Shutdown::Both);
}

/// One whole protocol message: `header` bytes, whose last four are the length of the rest plus
/// those four.
fn read_message(stream: &mut TcpStream, header: usize) -> io::Result<Vec<u8>> {
    let mut message = vec![0u8; header];
    stream.read_exact(&mut message)?;
    let length = u32::from_be_bytes(message[header - 4..].try_into().unwrap()) as usize;
    message.resize(header + length - 4, 0);
    stream.read_exact(&mut message[header..])?;
    Ok(message)
}

fn serve(client: TcpStream, server: TcpStream, armed: Arc<Mutex<Option<Cut>>>) {
    let lose_answer = Arc::new(AtomicBool::new(false));
    let between: Arc<Mutex<Option<Between>>> = Arc::default();

    let (mut from_client, mut to_server) = (
        client.try_clone().expect("client clone"),
        server.try_clone().expect("server clone"),
    );
    let (flag, work) = (Arc::clone(&lose_answer), Arc::clone(&between));
    std::thread::spawn(move || {
        let mut run = || -> io::Result<()> {
            // The startup message has no type byte; every later one has.
            let startup = read_message(&mut from_client, 4)?;
            to_server.write_all(&startup)?;
            loop {
                let message = read_message(&mut from_client, 5)?;
                if message[0] == b'Q' && &message[5..] == b"COMMIT\0" {
                    match armed.lock().unwrap().take() {
                        Some(Cut::NeverSend) => return Ok(()),
                        Some(Cut::LoseAnswer(closure)) => {
                            *work.lock().unwrap() = Some(closure);
                            flag.store(true, Ordering::SeqCst);
                        }
                        None => {}
                    }
                }
                to_server.write_all(&message)?;
            }
        };
        let _ = run();
        // An answer being dropped closes the connection itself, after the server has answered.
        if !flag.load(Ordering::SeqCst) {
            close(&from_client, &to_server);
        }
    });

    let (mut from_server, mut to_client) = (server, client);
    std::thread::spawn(move || {
        let mut run = || -> io::Result<()> {
            loop {
                let message = read_message(&mut from_server, 5)?;
                if lose_answer.load(Ordering::SeqCst) {
                    // `ReadyForQuery` ends the answer: the commit has landed.
                    if message[0] == b'Z' {
                        let closure = between.lock().unwrap().take();
                        if let Some(closure) = closure {
                            closure();
                        }
                        return Ok(());
                    }
                    continue;
                }
                to_client.write_all(&message)?;
            }
        };
        let _ = run();
        close(&from_server, &to_client);
    });
}
